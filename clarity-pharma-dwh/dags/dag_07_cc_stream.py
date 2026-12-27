"""
DAG 07 - Cold Chain (CC) Micro-batch Stream
===========================================
Phase 3, step 2. Every 2 minutes it takes the next readings from
data/cc/<wave>/07_iot_streaming_data.csv (built by scripts/build_cc_sources.py)
and loads them into PostgreSQL staging, so Grafana can show them live.

    pick_chunk ──► load_chunk ──► check_load

  * baseline is loaded in one run, then batch_1 and batch_2 arrive in chunks of
    5,000 rows (about 12 runs, 24 minutes, per wave).
  * Turn it on and off with the DAG's switch in the Airflow UI. It starts OFF.
    When it is turned on again it carries on where it stopped.
  * When every file is finished, runs are skipped and nothing is written.
  * Other chunk size: Airflow Variable cc_chunk_rows (for example 2500 = twice as long).

Tables (all new, except rejected_rows which dag_01 and dag_04 also use):
  cc_iot_readings       one row per good reading (PK SensorReadingID), with the
                        vehicle and the test breach label added
  cc_stream_metrics     one row per run: rows read / loaded / rejected, events per
                        second, latency. Also remembers how far each file was read
  cc_shipment_vehicle   the made-up fleet: which vehicle carried each shipment
  cc_test_breaches      the labelled test breaches
  rejected_rows         bad readings with the reason

Safety rules (project rule: never wipe data):
  * CREATE TABLE / INDEX IF NOT EXISTS and INSERT ... ON CONFLICT DO NOTHING only.
  * Readings, rejected rows and the metrics row of a run are saved in ONE
    transaction. If a run fails, none of them is saved and the next run reads the
    same rows again, so nothing is lost or loaded twice.
  * Phase 1 and 2 tables and DAGs are not touched.

LoadedAt is the time a row really arrived in PostgreSQL. Live panels must use
it, because EventTimestampUTC comes from the dataset (2023 to 2026).
"""

import os
import sys
import time
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from sqlalchemy import create_engine, text

DATA_DIR = "/opt/airflow/data"
CC_DIR = os.path.join(DATA_DIR, "cc")
SCRIPTS_DIR = "/opt/airflow/scripts"
STAGING_CONN = os.environ.get("STAGING_DB_CONN",
                              "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
WAVES = ["baseline", "batch_1", "batch_2"]
DEFAULT_CHUNK_ROWS = 5000

if SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_DIR)

# column -> type. The first 30 are the columns of file 07.
READING_COLUMNS = {
    "SensorReadingID": "VARCHAR(20)", "DeviceID": "VARCHAR(30) NOT NULL", "DeviceType": "VARCHAR(40)",
    "AssetType": "VARCHAR(15) NOT NULL", "ShipmentID": "VARCHAR(20)", "SSCC18": "VARCHAR(18)",
    "WarehouseID": "VARCHAR(10)", "StorageZoneID": "VARCHAR(20)",
    "EventTimestampUTC": "TIMESTAMP NOT NULL", "IngestionTimestampUTC": "TIMESTAMP",
    "EventSequenceNumber": "INTEGER", "TemperatureC": "NUMERIC(5,2) NOT NULL",
    "RelativeHumidityPct": "NUMERIC(5,2) NOT NULL", "Latitude": "NUMERIC(9,6)", "Longitude": "NUMERIC(9,6)",
    "DoorOpenFlag": "CHAR(1)", "ShockG": "NUMERIC(5,3)", "BatteryLevelPct": "NUMERIC(5,2)",
    "SignalStrengthDbm": "SMALLINT", "StorageMinTempC": "NUMERIC(4,1)", "StorageMaxTempC": "NUMERIC(4,1)",
    "MaxHumidityPct": "NUMERIC(4,1)", "TemperatureBreachFlag": "CHAR(1)", "HumidityBreachFlag": "CHAR(1)",
    "ThresholdBreachFlag": "CHAR(1)", "AlertSeverity": "VARCHAR(10)", "ReadingQuality": "VARCHAR(10)",
    "DataLatencySeconds": "INTEGER", "LateArrivalFlag": "CHAR(1)", "SourceStream": "VARCHAR(50)",
    # added while loading
    "VehicleID": "VARCHAR(15)", "CarrierID": "VARCHAR(10)", "TestBreachID": "VARCHAR(20)",
    "SourceBatch": "VARCHAR(20) NOT NULL", "LoadRunID": "VARCHAR(80) NOT NULL",
}
METRIC_COLUMNS = {
    "Wave": "VARCHAR(20)", "FromRow": "INTEGER", "ToRow": "INTEGER NOT NULL", "FileRows": "INTEGER NOT NULL",
    "FileBytes": "BIGINT NOT NULL", "RowsRead": "INTEGER NOT NULL", "RowsLoaded": "INTEGER NOT NULL",
    "RowsRejected": "INTEGER NOT NULL", "NullDeviceID": "INTEGER", "TempNotANumber": "INTEGER",
    "TempImpossible": "INTEGER", "DuplicateReading": "INTEGER", "OtherRejected": "INTEGER",
    "TempBreaches": "INTEGER", "HumidityBreaches": "INTEGER", "ShockAlerts": "INTEGER",
    "TestBreachReadings": "INTEGER", "LateArrivals": "INTEGER", "AvgLatencySec": "NUMERIC(10,2)",
    "MaxLatencySec": "INTEGER", "LoadSec": "NUMERIC(10,2)", "EventsPerSec": "NUMERIC(12,2)",
    "FirstEventUTC": "TIMESTAMP", "LastEventUTC": "TIMESTAMP", "LoadRunID": "VARCHAR(80) NOT NULL",
}


def _table(name, cols, pk):
    body = ",\n  ".join(f'"{c}" {t}' for c, t in cols.items())
    return (f'CREATE TABLE IF NOT EXISTS public.{name} (\n  {body},\n'
            f'  "LoadedAt" TIMESTAMPTZ NOT NULL DEFAULT now(),\n'
            f'  PRIMARY KEY ({", ".join(chr(34) + c + chr(34) for c in pk)})\n)')


DDL = [
    _table("cc_iot_readings", READING_COLUMNS, ["SensorReadingID"]),
    _table("cc_stream_metrics", METRIC_COLUMNS, ["Wave", "FromRow"]),
    _table("cc_shipment_vehicle", {
        "ShipmentID": "VARCHAR(20)", "VehicleID": "VARCHAR(15) NOT NULL", "CarrierID": "VARCHAR(10) NOT NULL",
        "CarrierName": "VARCHAR(60)", "TransportMode": "VARCHAR(20)", "VehicleType": "VARCHAR(25)",
        "SourceBatch": "VARCHAR(20) NOT NULL"}, ["ShipmentID"]),
    _table("cc_test_breaches", {
        "TestBreachID": "VARCHAR(20)", "Wave": "VARCHAR(20) NOT NULL", "Story": "VARCHAR(80)",
        "AssetType": "VARCHAR(15)", "DeviceID": "VARCHAR(30) NOT NULL", "ShipmentID": "VARCHAR(20)",
        "VehicleID": "VARCHAR(15)", "CarrierID": "VARCHAR(10)", "WarehouseID": "VARCHAR(10)",
        "StorageZoneID": "VARCHAR(20)", "BreachType": "VARCHAR(15)", "Side": "VARCHAR(10)",
        "StartTimeUTC": "TIMESTAMP NOT NULL", "EndTimeUTC": "TIMESTAMP NOT NULL", "ReadingCount": "INTEGER",
        "DurationMinutes": "INTEGER", "PeakOutsideLimit": "NUMERIC(5,2)", "PeakUnit": "VARCHAR(12)"},
        ["TestBreachID"]),
    # same columns as dag_01 / dag_04 use; normally it exists already
    'CREATE TABLE IF NOT EXISTS public.rejected_rows ("TableName" TEXT, "BatchFolder" TEXT, "Reason" TEXT, '
    '"RowData" TEXT, "RejectedAt" TIMESTAMP)',
    'CREATE INDEX IF NOT EXISTS ix_cc_iot_loadedat ON public.cc_iot_readings ("LoadedAt")',
    'CREATE INDEX IF NOT EXISTS ix_cc_iot_device_time ON public.cc_iot_readings ("DeviceID", "EventTimestampUTC")',
    'CREATE INDEX IF NOT EXISTS ix_cc_iot_batch ON public.cc_iot_readings ("SourceBatch")',
]


# ══════════════════════════════════════════════
# Helpers
# ══════════════════════════════════════════════
def iot_path(wave):
    return os.path.join(CC_DIR, wave, "07_iot_streaming_data.csv")


def insert_rows(con, table, df):
    """INSERT ... ON CONFLICT DO NOTHING inside the caller's transaction. Returns rows really inserted."""
    if df.empty:
        return 0
    from psycopg2.extras import execute_values
    cols = ", ".join(f'"{c}"' for c in df.columns)
    rows = list(df.astype(object).where(df.notna(), None).itertuples(index=False, name=None))
    with con.connection.cursor() as cur:
        got = execute_values(cur, f"INSERT INTO public.{table} ({cols}) VALUES %s ON CONFLICT DO NOTHING RETURNING 1",
                             rows, page_size=5000, fetch=True)
    return len(got)


def read_text(path):
    return pd.read_csv(path, dtype=str, keep_default_na=False)


# ══════════════════════════════════════════════
# Task 1: which rows are next?
# ══════════════════════════════════════════════
def pick_chunk(**context):
    """Pushes the next chunk (wave, first row, number of rows), or skips the run if nothing is left."""
    engine = create_engine(STAGING_CONN)
    with engine.begin() as con:
        for ddl in DDL:
            con.execute(text(ddl))
        done = {r.Wave: r for r in con.execute(text(
            'SELECT "Wave", MAX("ToRow") AS next_row, MAX("FileRows") AS file_rows, MAX("FileBytes") AS file_bytes '
            'FROM public.cc_stream_metrics GROUP BY "Wave"'))}
    for wave in WAVES:
        path = iot_path(wave)
        if not os.path.exists(path):
            print(f"{path} does not exist. Run build_cc_sources.py to stream {wave}. Nothing to do.")
            return False
        d = done.get(wave)
        size = os.path.getsize(path)
        if d and size != d.file_bytes:
            raise AirflowException(f"{path} changed since streaming started ({d.file_bytes:,} -> {size:,} bytes). "
                                   "Put the original file back: rows already loaded would no longer match.")
        if d and d.next_row >= d.file_rows:
            continue                                        # this wave is finished
        start = d.next_row if d else 0
        if start == 0:                                      # first chunk of a wave: check its files first
            from cc_source_checks import run_checks
            run_checks(DATA_DIR, wave, fail_on_error=True)
        chunk = int(Variable.get("cc_chunk_rows", default_var=DEFAULT_CHUNK_ROWS))
        if chunk < 1:
            raise AirflowException(f"Airflow Variable cc_chunk_rows must be at least 1, got {chunk}")
        rows = None if wave == "baseline" else chunk        # baseline in one go
        context["ti"].xcom_push(key="chunk", value={"wave": wave, "start": start, "rows": rows})
        print(f"Next: {wave}, from row {start:,}, " + (f"{rows:,} rows" if rows else "the whole file"))
        return True
    print("All waves are fully streamed. Nothing to do. You can switch this DAG off.")
    return False


# ══════════════════════════════════════════════
# Task 2: validate and load the chunk
# ══════════════════════════════════════════════
def load_chunk(**context):
    from cc_source_checks import SHOCK_LIMIT_G, reject_reasons, typed

    c = context["ti"].xcom_pull(task_ids="pick_chunk", key="chunk")
    wave, start = c["wave"], c["start"]
    run_id = context["run_id"][:80]
    path = iot_path(wave)
    whole = read_text(path)
    raw = whole.iloc[start:start + c["rows"] if c["rows"] else None].reset_index(drop=True)
    t0 = time.time()
    engine = create_engine(STAGING_CONN)

    # vehicle and test breach labels
    veh = read_text(os.path.join(CC_DIR, wave, "_shipment_vehicle.csv"))
    tests_path = os.path.join(CC_DIR, wave, "_test_breaches.csv")
    tests = read_text(tests_path) if os.path.exists(tests_path) else pd.DataFrame()

    with engine.begin() as con:                             # one transaction: all of it or none of it
        insert_rows(con, "cc_shipment_vehicle", veh.assign(SourceBatch=wave))
        if len(tests):
            insert_rows(con, "cc_test_breaches", tests.mask(tests == ""))

        seen = [r[0] for r in con.execute(
            text('SELECT "SensorReadingID" FROM public.cc_iot_readings WHERE "SensorReadingID" = ANY(:ids)'),
            {"ids": raw.SensorReadingID.tolist()})]
        reason = reject_reasons(raw, seen)
        bad = raw[reason != ""]
        good = typed(raw[reason == ""])
        for col in ("SignalStrengthDbm", "Latitude", "Longitude"):
            good[col] = pd.to_numeric(good[col])
        by_ship = veh.set_index("ShipmentID")
        good["VehicleID"] = good.ShipmentID.map(by_ship.VehicleID)
        good["CarrierID"] = good.ShipmentID.map(by_ship.CarrierID)
        good["TestBreachID"] = None
        for t in tests.itertuples():
            inside = ((good.DeviceID == t.DeviceID) & (good.EventTimestampUTC >= pd.Timestamp(t.StartTimeUTC))
                      & (good.EventTimestampUTC < pd.Timestamp(t.EndTimeUTC)))
            good.loc[inside, "TestBreachID"] = t.TestBreachID
        good["SourceBatch"], good["LoadRunID"] = wave, run_id
        out = good[list(READING_COLUMNS)]
        loaded = insert_rows(con, "cc_iot_readings", out.mask(out == ""))
        if loaded != len(good):
            raise AirflowException(f"{len(good):,} good rows but {loaded:,} inserted: nothing was saved")

        insert_rows(con, "rejected_rows", pd.DataFrame({
            "TableName": "cc_iot_readings", "BatchFolder": wave, "Reason": reason[reason != ""],
            "RowData": [r.to_json() for _, r in bad.iterrows()], "RejectedAt": datetime.now()}))

        sec = time.time() - t0
        why = reason.value_counts()
        named = {"NullDeviceID": "NULL_DEVICE_ID", "TempNotANumber": "TEMP_NOT_A_NUMBER",
                 "TempImpossible": "TEMP_IMPOSSIBLE", "DuplicateReading": "DUPLICATE_READING"}
        m = {"Wave": wave, "FromRow": start, "ToRow": start + len(raw), "FileRows": len(whole),
             "FileBytes": os.path.getsize(path), "RowsRead": len(raw), "RowsLoaded": loaded, "RowsRejected": len(bad),
             **{k: int(why.get(v, 0)) for k, v in named.items()},
             "OtherRejected": len(bad) - int(sum(why.get(v, 0) for v in named.values())),
             "TempBreaches": int((good.TemperatureBreachFlag == "Y").sum()),
             "HumidityBreaches": int((good.HumidityBreachFlag == "Y").sum()),
             "ShockAlerts": int((good.ShockG > SHOCK_LIMIT_G).sum()),
             "TestBreachReadings": int(good.TestBreachID.notna().sum()),
             "LateArrivals": int((good.LateArrivalFlag == "Y").sum()),
             "AvgLatencySec": round(float(good.DataLatencySeconds.mean()), 2) if len(good) else None,
             "MaxLatencySec": int(good.DataLatencySeconds.max()) if len(good) else None,
             "LoadSec": round(sec, 2), "EventsPerSec": round(len(raw) / max(sec, 0.01), 2),
             "FirstEventUTC": good.EventTimestampUTC.min() if len(good) else None,
             "LastEventUTC": good.EventTimestampUTC.max() if len(good) else None, "LoadRunID": run_id}
        if insert_rows(con, "cc_stream_metrics", pd.DataFrame([m])) != 1:
            raise AirflowException(f"{wave} from row {start:,} was already loaded by another run: nothing was saved")

    print(f"{wave}: rows {start:,} to {m['ToRow']:,} of {len(whole):,} ({100 * m['ToRow'] / len(whole):.0f}%)")
    print(f"  loaded {loaded:,}, rejected {len(bad):,} {why.drop('', errors='ignore').to_dict()}")
    print(f"  {m['EventsPerSec']:,.0f} events/sec, average latency {m['AvgLatencySec']} s")
    print(f"  readings from {m['FirstEventUTC']} to {m['LastEventUTC']}")
    if m["TestBreachReadings"]:
        print(f"  test breaches in this chunk: {sorted(good.TestBreachID.dropna().unique())}")
    context["ti"].xcom_push(key="wave", value=wave)


# ══════════════════════════════════════════════
# Task 3: does the database agree with the log?
# ══════════════════════════════════════════════
def check_load(**context):
    wave = context["ti"].xcom_pull(task_ids="load_chunk", key="wave")
    engine = create_engine(STAGING_CONN)
    with engine.connect() as con:
        def one(sql):
            return con.execute(text(sql), {"w": wave}).one()

        m = one('SELECT COUNT(*) AS runs, SUM("RowsRead") AS read, SUM("RowsLoaded") AS loaded, '
                'SUM("RowsRejected") AS rejected, MAX("ToRow") AS upto, MAX("FileRows") AS file_rows '
                'FROM public.cc_stream_metrics WHERE "Wave" = :w')
        r = one('SELECT COUNT(*) AS n, COUNT(*) FILTER (WHERE "AssetType" = \'Shipment\' AND "VehicleID" IS NULL) '
                'AS no_vehicle FROM public.cc_iot_readings WHERE "SourceBatch" = :w')
        rej = one('SELECT COUNT(*) AS n FROM public.rejected_rows '
                  'WHERE "TableName" = \'cc_iot_readings\' AND "BatchFolder" = :w').n
        late = one('SELECT COUNT(*) AS n FROM public.cc_iot_readings WHERE "SourceBatch" = :w '
                   'AND "TestBreachID" IS NOT NULL AND "ThresholdBreachFlag" <> \'Y\'').n
    checks = {
        "no gap between chunks (rows read = last row)": m.read == m.upto,
        "read = loaded + rejected": m.read == m.loaded + m.rejected,
        "cc_iot_readings has every loaded row": r.n == m.loaded,
        "rejected_rows has every rejected row": rej == m.rejected,
        "every truck reading has a vehicle": r.no_vehicle == 0,
        "every labelled test reading is a breach": late == 0,
    }
    for name, ok in checks.items():
        print(f"  [{'ok  ' if ok else 'FAIL'}] {name}")
    print(f"{wave}: {m.upto:,} of {m.file_rows:,} rows after {m.runs} runs, "
          f"{m.loaded:,} loaded, {m.rejected:,} rejected" + (" - wave finished" if m.upto == m.file_rows else ""))
    bad = [n for n, ok in checks.items() if not ok]
    if bad:
        raise AirflowException(f"{wave}: " + "; ".join(bad))


# ──────────────────────────────────────────────
# DAG
# ──────────────────────────────────────────────
dag = DAG(
    dag_id="dag_07_cc_stream",
    default_args={"owner": "clarity_pharma", "retries": 1, "retry_delay": timedelta(seconds=20),
                  "execution_timeout": timedelta(minutes=15)},
    description="CC: every 2 minutes, load the next sensor readings into PostgreSQL (live for Grafana)",
    schedule_interval="*/2 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,                     # no back-fill of the time it was off
    max_active_runs=1,                 # chunks must be loaded one after another
    is_paused_upon_creation=True,      # starts OFF: switch it on in the Airflow UI
    tags=["cc", "stream", "staging"],
)

t_pick = ShortCircuitOperator(task_id="pick_chunk", python_callable=pick_chunk, dag=dag)
t_load = PythonOperator(task_id="load_chunk", python_callable=load_chunk, dag=dag)
t_check = PythonOperator(task_id="check_load", python_callable=check_load, dag=dag)

t_pick >> t_load >> t_check
