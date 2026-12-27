"""
DAG 08 - Cold Chain (CC) Transform to DuckDB star schema
========================================================
Phase 3, step 4. Reads the sensor readings that dag_07 has put in PostgreSQL and
builds the cold chain mart in the SAME DuckDB file as Phase 1 and 2.

    check_inputs ─► create_cc_schema ─► load_dimensions ─► load_fact_hourly
                 ─► load_fact_excursions ─► load_fact_shipments ─► dq_checks

New dimensions (Unknown row SK 0 in both):
  DimDevice    one row per logger        (first / last seen are updated each run)
  DimVehicle   the made-up fleet, 4 vehicles per carrier
Reused:
  DimStorageZone  gets the logger zones that file 04 does not have (insert only)
  DimDate, DimMedicine (Phase 1), DimWarehouse, DimCarrier, DimProductionBatch,
  DimDeliveryProfile, FactInventorySnapshot, FactReplenishment (Phase 2): only read
New facts:
  FactHourlyThermalExposure  logger x hour
  FactExcursionEvent         one row per breach
  FactShipmentColdChain      one row per shipment

Run it at any time, also while dag_07 is still streaming. It takes everything
that is ready and leaves the rest for the next run:
  * An hour is added once it is finished. "Finished" = the stream is 4 hours past
    it (3 hours until the logger's next reading + 1 hour for late arrivals), or
    the whole file of that wave has been streamed.
  * A breach is added once a good reading has ended it (or the truck has arrived).
  * A shipment is added once it was delivered and its hours are finished.
  * A wave waits until Phase 2 has loaded it (dag_05), because the limits and the
    stock values come from there.

Rules:
  * Limits: the tightest limit of the medicines that are in the zone that day
    (FactInventorySnapshot) or on the truck (FactReplenishment), by the DimMedicine
    version valid on that date. A zone without stock uses the zone's own limit.
    DimMedicine has no humidity limit, so that one comes from master_data.
  * Minutes of a reading: until the logger's next reading, at most 180. The last
    reading of a logger gets the same minutes as the one before it.
  * Shock alert: above 2.5 g.
  * StockValueAtRiskPKR is an estimate. It is 0 when the zone held no stock that
    day, and empty (NULL) when file 04 does not have the zone: then we cannot tell.
  * TestBreachID is filled on the breaches we added on purpose, so a report can
    always tell them from the rest.

Safety (project rule: never wipe data):
  * CREATE TABLE IF NOT EXISTS and inserts of new keys only. No DROP, no
    TRUNCATE, no DELETE, no replace. Running it again adds 0 rows.
  * Two things are UPDATEd: DimDevice first / last seen, and date keys. Phase 1
    dag_02 numbers DimDate again on every run, so every fact also keeps its real
    date and this DAG first puts shifted keys right (as dag_06 does for Phase 2).
  * No FOREIGN KEY constraints to Phase 1 tables (they would make dag_02 fail).
    dq_checks tests the keys instead.

Trigger by hand, no config needed. Row counts go to cc_transform_metrics and the
checks to cc_dwh_check_metrics (PostgreSQL + data/exports/*.csv).
"""

import os
import sys
import time
from datetime import datetime, timedelta

import duckdb
import pandas as pd
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text

DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
DATA_DIR = "/opt/airflow/data"
SCRIPTS_DIR = "/opt/airflow/scripts"
METRICS_DIR = os.path.join(DATA_DIR, "exports")
STAGING_CONN = os.environ.get("STAGING_DB_CONN",
                              "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
WAVES = ["baseline", "batch_1", "batch_2"]
MAX_READING_MIN = 180            # a reading counts until the next one, at most 3 hours
LATE_ARRIVAL_MIN = 60            # the slowest reading arrives 1 hour after it was measured
SETTLE_MIN = MAX_READING_MIN + LATE_ARRIVAL_MIN
SHOCK_LIMIT_G = 2.5
COLD_LIMITS = (2, 8)             # for logger zones that file 04 does not have

if SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_DIR)
from inv_chain import wait_for_sdi_idle  # noqa: E402

# ──────────────────────────────────────────────
# DDL (CREATE IF NOT EXISTS only)
# ──────────────────────────────────────────────
LINEAGE = "SourceBatch VARCHAR NOT NULL, LoadRunID VARCHAR NOT NULL, LoadedAt TIMESTAMP NOT NULL"

DDL = [
    """CREATE TABLE IF NOT EXISTS DimDevice (
        DeviceSK INTEGER PRIMARY KEY, DeviceID VARCHAR NOT NULL, DeviceType VARCHAR, AssetType VARCHAR,
        SourceStream VARCHAR, WarehouseID VARCHAR, StorageZoneID VARCHAR, ShipmentID VARCHAR,
        MonitoredCondition VARCHAR, FirstSeenUTC TIMESTAMP, LastSeenUTC TIMESTAMP,
        SourceBatch VARCHAR, LoadedAt TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS DimVehicle (
        VehicleSK INTEGER PRIMARY KEY, VehicleID VARCHAR NOT NULL, CarrierSK INTEGER, CarrierName VARCHAR,
        TransportMode VARCHAR, VehicleType VARCHAR, IsRefrigerated BOOLEAN, LoadedAt TIMESTAMP)""",
    f"""CREATE TABLE IF NOT EXISTS FactHourlyThermalExposure (
        ExposureDateSK INTEGER NOT NULL, HourOfDay SMALLINT NOT NULL, DeviceSK INTEGER NOT NULL,
        WarehouseSK INTEGER, StorageZoneSK INTEGER, VehicleSK INTEGER, CarrierSK INTEGER,
        ReadingCount INTEGER, MinTempC DECIMAL(5,2), AvgTempC DECIMAL(5,2), MaxTempC DECIMAL(5,2),
        MinHumidityPct DECIMAL(5,2), AvgHumidityPct DECIMAL(5,2), MaxHumidityPct DECIMAL(5,2),
        AppliedMinTempC DECIMAL(4,1), AppliedMaxTempC DECIMAL(4,1), AppliedMaxHumidityPct DECIMAL(4,1),
        MinutesOutOfRange INTEGER, DegreeMinutesAboveMax DECIMAL(10,2), DegreeMinutesBelowMin DECIMAL(10,2),
        TempBreachCount INTEGER, HumidityBreachCount INTEGER, ShockEventCount INTEGER, MaxShockG DECIMAL(5,3),
        ExposureDate DATE NOT NULL, {LINEAGE})""",
    f"""CREATE TABLE IF NOT EXISTS FactExcursionEvent (
        ExcursionEventSK INTEGER PRIMARY KEY, StartDateSK INTEGER NOT NULL, DeviceSK INTEGER NOT NULL,
        WarehouseSK INTEGER, StorageZoneSK INTEGER, VehicleSK INTEGER, CarrierSK INTEGER,
        StartTimeUTC TIMESTAMP NOT NULL, EndTimeUTC TIMESTAMP, DurationMinutes INTEGER, ReadingCount INTEGER,
        MaxTempDeviationC DECIMAL(5,2), StockValueAtRiskPKR DECIMAL(16,2), BreachType VARCHAR,
        ShipmentID VARCHAR, TestBreachID VARCHAR, StartDate DATE NOT NULL, {LINEAGE})""",
    f"""CREATE TABLE IF NOT EXISTS FactShipmentColdChain (
        ShipmentColdChainSK INTEGER PRIMARY KEY, DispatchDateSK INTEGER, PromisedDeliveryDateSK INTEGER,
        ActualDeliveryDateSK INTEGER, CarrierSK INTEGER, VehicleSK INTEGER, WarehouseSK INTEGER,
        DeviceSK INTEGER, DeliveryProfileSK INTEGER,
        ShippedQuantityPacks INTEGER, ReceivedQuantityPacks INTEGER, DamagedQuantityPacks INTEGER,
        ShortQuantityPacks INTEGER, DistanceMiles INTEGER, PlannedTransitHours INTEGER,
        ActualTransitMinutes INTEGER, FreightCostPKR DECIMAL(14,2), FreightCostPerPackPKR DECIMAL(12,4),
        FreightCostPerMilePKR DECIMAL(12,4), OnTimeFlag SMALLINT, InFullFlag SMALLINT, OTIFFlag SMALLINT,
        OTIFInSpecFlag SMALLINT, DeliveryDelayDays INTEGER, ReadingCount INTEGER, ExcursionMinutes INTEGER,
        MaxTempC DECIMAL(5,2), MinTempC DECIMAL(5,2), MaxShockG DECIMAL(5,3), ShockEventCount INTEGER,
        ColdChainExcursionFlag SMALLINT, HasLoggerFlag SMALLINT, ShipmentID VARCHAR NOT NULL,
        SSCC18 VARCHAR, SealNumber VARCHAR,
        DispatchDate DATE, PromisedDeliveryDate DATE, ActualDeliveryDate DATE, {LINEAGE})""",
    """INSERT INTO DimDevice (DeviceSK, DeviceID, DeviceType, AssetType, SourceStream, MonitoredCondition)
       SELECT 0, 'UNKNOWN', 'No logger', 'Unknown', 'Unknown', 'Unknown'
       WHERE NOT EXISTS (SELECT 1 FROM DimDevice WHERE DeviceSK = 0)""",
    """INSERT INTO DimVehicle (VehicleSK, VehicleID, CarrierSK, CarrierName, TransportMode, VehicleType, IsRefrigerated)
       SELECT 0, 'UNKNOWN', 0, 'Unknown carrier', 'Unknown', 'No vehicle', FALSE
       WHERE NOT EXISTS (SELECT 1 FROM DimVehicle WHERE VehicleSK = 0)""",
]

# With these the database itself refuses a second row for the same key
UNIQUE = {
    "ux_cc_hourly": "FactHourlyThermalExposure (DeviceSK, ExposureDate, HourOfDay)",
    "ux_cc_event": "FactExcursionEvent (DeviceSK, StartTimeUTC)",
    "ux_cc_shipment": "FactShipmentColdChain (ShipmentID)",
}

# fact -> {date key column: real date column}
DATE_KEYS = {
    "FactHourlyThermalExposure": {"ExposureDateSK": "ExposureDate"},
    "FactExcursionEvent": {"StartDateSK": "StartDate"},
    "FactShipmentColdChain": {"DispatchDateSK": "DispatchDate", "PromisedDeliveryDateSK": "PromisedDeliveryDate",
                              "ActualDeliveryDateSK": "ActualDeliveryDate"},
}
PHASE_1_2_TABLES = ["DimDate", "DimMedicine", "DimWarehouse", "DimStorageZone", "DimCarrier", "DimProductionBatch",
                    "DimDeliveryProfile", "FactReplenishment", "FactInventorySnapshot"]


# ══════════════════════════════════════════════
# Helpers (same style as dag_05)
# ══════════════════════════════════════════════
def duck(read_only=False):
    """DuckDB allows one writer. SDI (dag_00..dag_03) goes first; then wait up to
    10 minutes if another program still has the file open."""
    if not read_only:
        wait_for_sdi_idle()
    last = None
    for attempt in range(30):
        try:
            return duckdb.connect(DUCKDB_PATH, read_only=read_only)
        except duckdb.IOException as e:
            last = e
            print(f"DuckDB busy, retry {attempt + 1}/30 in 20s: {e}")
            time.sleep(20)
    raise AirflowException(f"could not open {DUCKDB_PATH}. Close Power BI or any other program that uses it: {last}")


def staging(sql, **params):
    return pd.read_sql(text(sql), create_engine(STAGING_CONN), params=params)


def save_log(name, rows):
    """Append to data/exports/<name>.csv and to PostgreSQL."""
    if not rows:
        return
    os.makedirs(METRICS_DIR, exist_ok=True)
    path = os.path.join(METRICS_DIR, f"{name}.csv")
    df = pd.DataFrame(rows)
    df.to_csv(path, mode="a", header=not os.path.exists(path), index=False)
    try:
        df.to_sql(name, create_engine(STAGING_CONN), schema="public", if_exists="append", index=False)
    except Exception as e:
        print(f"could not write {name} to Postgres: {e}")


class Checks:
    def __init__(self, stage, context):
        self.stage, self.run_id, self.rows = stage, context["run_id"], []

    def add(self, obj, name, failed, total=None, severity="ERROR", detail=""):
        failed = int(failed or 0)
        status = "INFO" if severity == "INFO" else "PASS" if failed == 0 else "FAIL" if severity == "ERROR" else "WARN"
        self.rows.append({"RunID": self.run_id, "Stage": self.stage, "Wave": "all", "Object": obj, "CheckName": name,
                          "Severity": severity, "Status": status, "FailedRows": failed,
                          "TotalRows": None if total is None else int(total), "Detail": str(detail)[:500],
                          "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        print(f"[{status:4s}] {obj:26s} {name}" + (f"  {failed:,}" if failed else "")
              + (f" of {int(total):,}" if failed and total else "") + (f"  | {detail}" if detail != "" else ""))

    def finish(self):
        save_log("cc_dwh_check_metrics", self.rows)
        fails = [r for r in self.rows if r["Status"] == "FAIL"]
        warns = sum(r["Status"] == "WARN" for r in self.rows)
        print(f"\n--- {self.stage}: {len(self.rows) - len(fails) - warns} ok, {warns} warnings, {len(fails)} errors ---")
        if fails:
            raise AirflowException(f"{len(fails)} checks failed in {self.stage}:\n" + "\n".join(
                f"  {r['Object']}: {r['CheckName']} ({r['FailedRows']}) {r['Detail']}" for r in fails))


def log_load(context, obj, rows_in, inserted, skipped, t0, note=""):
    print(f"{obj}: {inserted:,} new rows, {skipped:,} already loaded, {time.time() - t0:.1f}s. {note}")
    save_log("cc_transform_metrics", [{
        "RunID": context["run_id"], "Wave": "all", "Object": obj, "RowsIn": int(rows_in),
        "RowsInserted": int(inserted), "RowsAlreadyLoaded": int(skipped), "LoadTimeSec": round(time.time() - t0, 2),
        "Note": note[:300], "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}])


def one(con, sql, params=None):
    return con.execute(sql, params or []).fetchone()[0] or 0


def in_transaction(con, *statements):
    """All statements or none. Each item is SQL or (SQL, parameters)."""
    con.execute("BEGIN TRANSACTION")
    try:
        for s in statements:
            con.execute(*(s if isinstance(s, tuple) else (s,)))
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise


def get_plan(context):
    return context["ti"].xcom_pull(task_ids="check_inputs", key="plan")


def load_checked_readings(con, plan):
    """
    TEMP table _checked (gone when the connection closes): every reading of the
    waves in the plan, with the limits, the breach flags and its minutes.
    Settled = the hour of this reading is finished (see the top of this file).
    """
    w = pd.DataFrame(plan["waves"])
    w["streamed_to"] = pd.to_datetime(w.streamed_to)
    con.register("_waves", w)
    r = staging('SELECT "DeviceID", "AssetType", "ShipmentID", "StorageZoneID", "EventTimestampUTC" AS ts, '
                '"TemperatureC" AS temp, "RelativeHumidityPct" AS hum, "ShockG" AS shock, "StorageMinTempC" AS row_lo, '
                '"StorageMaxTempC" AS row_hi, "MaxHumidityPct" AS row_hum, "TestBreachID", "SourceBatch", '
                '("ThresholdBreachFlag" = \'Y\') AS row_flag FROM cc_iot_readings '
                'WHERE "LoadedAt" <= CAST(:c AS TIMESTAMPTZ) AND "SourceBatch" = ANY(:w)',
                c=plan["cutoff"], w=[x["wave"] for x in plan["waves"]])
    con.execute("SET GLOBAL pandas_analyze_sample = 0")      # text columns are text; DuckDB 0.10.0 can fail while guessing
    con.register("_readings", r)
    hum = staging('SELECT "MedicineID", MIN("MaxHumidityPct")::float AS max_hum FROM master_data GROUP BY 1')
    con.register("_humidity", hum)
    con.execute(f"""
        CREATE TEMP TABLE _checked AS
        WITH med AS (            -- limits per medicine version; the first version also covers earlier dates
            SELECT m.MedicineID, h.max_hum,
                   CAST(regexp_extract(StorageCondition, '^(-?[0-9.]+)C to (-?[0-9.]+)C', 1) AS DOUBLE) AS lo,
                   CAST(regexp_extract(StorageCondition, '^(-?[0-9.]+)C to (-?[0-9.]+)C', 2) AS DOUBLE) AS hi,
                   CASE WHEN ROW_NUMBER() OVER (PARTITION BY m.MedicineID ORDER BY ValidFrom) = 1
                        THEN DATE '1900-01-01' ELSE ValidFrom END AS from_d, ValidTo AS to_d
            FROM DimMedicine m LEFT JOIN _humidity h USING (MedicineID) WHERE MedicineSK <> 0
        ), zone_limit AS (       -- tightest limit of the stock in a zone on a day
            SELECT z.StorageZoneID, i.SnapshotDate, MAX(lo) AS lo, MIN(hi) AS hi, MIN(max_hum) AS hum
            FROM (SELECT DISTINCT StorageZoneSK, SnapshotDate, MedicineID FROM FactInventorySnapshot) i
            JOIN DimStorageZone z USING (StorageZoneSK)
            JOIN med ON med.MedicineID = i.MedicineID AND i.SnapshotDate BETWEEN from_d AND to_d
            GROUP BY 1, 2
        ), truck_limit AS (      -- tightest limit of the medicines on a shipment
            SELECT f.ShipmentID, MAX(lo) AS lo, MIN(hi) AS hi, MIN(max_hum) AS hum
            FROM FactReplenishment f JOIN med ON med.MedicineID = f.MedicineID AND f.DispatchDate BETWEEN from_d AND to_d
            GROUP BY 1
        ), limits AS (
            SELECT r.* REPLACE (CAST(r.ts AS TIMESTAMP) AS ts),
                   CAST(COALESCE(zl.lo, tl.lo, z.ZoneMinTempC, r.row_lo) AS DECIMAL(4,1)) AS lo,
                   CAST(COALESCE(zl.hi, tl.hi, z.ZoneMaxTempC, r.row_hi) AS DECIMAL(4,1)) AS hi,
                   CAST(COALESCE(zl.hum, tl.hum, r.row_hum) AS DECIMAL(4,1)) AS max_hum,
                   CASE WHEN zl.lo IS NOT NULL THEN 'medicines in the zone' WHEN tl.lo IS NOT NULL THEN
                        'medicines on the truck' ELSE 'no stock that day: zone limit' END AS limit_from
            FROM _readings r
            LEFT JOIN zone_limit zl ON zl.StorageZoneID = r.StorageZoneID AND zl.SnapshotDate = CAST(r.ts AS DATE)
            LEFT JOIN truck_limit tl ON tl.ShipmentID = r.ShipmentID
            LEFT JOIN DimStorageZone z ON z.StorageZoneID = r.StorageZoneID
        ), timed AS (
            SELECT l.* EXCLUDE (temp, hum, shock), CAST(temp AS DECIMAL(5,2)) AS temp, CAST(hum AS DECIMAL(5,2)) AS hum,
                   CAST(shock AS DECIMAL(5,3)) AS shock,
                   LEAD(ts) OVER d AS next_ts, LAG(ts) OVER d AS prev_ts,
                   (w.finished OR date_trunc('hour', ts) + INTERVAL {60 + SETTLE_MIN} MINUTE <= w.streamed_to) AS settled
            FROM limits l JOIN _waves w ON w.wave = l.SourceBatch
            WINDOW d AS (PARTITION BY DeviceID ORDER BY ts)
        )
        SELECT *, CAST(LEAST({MAX_READING_MIN}, COALESCE(date_diff('minute', ts, next_ts), date_diff('minute', prev_ts, ts),
                        CASE WHEN AssetType = 'WarehouseZone' THEN {MAX_READING_MIN} ELSE 0 END)) AS INTEGER) AS mins,
               GREATEST(temp - hi, 0) AS above, GREATEST(lo - temp, 0) AS below,
               (temp > hi OR temp < lo) AS t_bad, (hum > max_hum) AS h_bad, (shock > {SHOCK_LIMIT_G}) AS s_bad
        FROM timed""")
    return len(r)


# device -> every key a fact row needs
DEVICE_KEYS = """
    SELECT d.DeviceSK, d.DeviceID, COALESCE(w.WarehouseSK, 0) AS WarehouseSK, COALESCE(z.StorageZoneSK, 0) AS StorageZoneSK,
           COALESCE(v.VehicleSK, 0) AS VehicleSK, COALESCE(v.CarrierSK, 0) AS CarrierSK
    FROM DimDevice d
    LEFT JOIN DimWarehouse w ON w.WarehouseID = d.WarehouseID
    LEFT JOIN DimStorageZone z ON z.StorageZoneID = d.StorageZoneID
    LEFT JOIN _ship_vehicle sv ON sv.ShipmentID = d.ShipmentID
    LEFT JOIN DimVehicle v ON v.VehicleID = sv.VehicleID"""


def register_vehicles(con):
    con.register("_ship_vehicle", staging('SELECT * FROM cc_shipment_vehicle'))


# ══════════════════════════════════════════════
# Task 1: what is ready?
# ══════════════════════════════════════════════
def check_inputs(**context):
    checks = Checks("check_inputs", context)
    if staging("SELECT to_regclass('public.cc_stream_metrics')::text AS t").t[0] is None:
        raise AirflowException("dag_07 has not run yet. Switch on dag_07_cc_stream first.")
    # Everything saved up to this moment. All tasks use the same moment, so they
    # agree with each other even if dag_07 loads more rows in the meantime.
    m = staging('SELECT m."Wave" AS wave, MAX("ToRow") AS upto, MAX("FileRows") AS file_rows, '
                'MAX(MAX(m."LoadedAt")) OVER ()::text AS cutoff FROM cc_stream_metrics m GROUP BY 1').set_index("wave")
    if m.empty:
        raise AirflowException("dag_07 has not loaded anything yet. Switch on dag_07_cc_stream and wait 2 minutes.")
    cutoff = m.cutoff.iloc[0]
    seen = staging('SELECT "SourceBatch" AS wave, COUNT(*) AS n, MAX("IngestionTimestampUTC") AS streamed_to, '
                   'MAX("DataLatencySeconds") AS slowest FROM cc_iot_readings '
                   'WHERE "LoadedAt" <= CAST(:c AS TIMESTAMPTZ) GROUP BY 1', c=cutoff).set_index("wave")
    checks.add("cc_iot_readings", f"no reading arrives more than {LATE_ARRIVAL_MIN} minutes late",
               max(0, seen.slowest.max() - LATE_ARRIVAL_MIN * 60), None, "WARN", f"slowest {seen.slowest.max() / 60:.0f} min")

    con = duck(read_only=True)
    tables = set(con.execute("SELECT table_name FROM information_schema.tables").df().table_name)
    for t in PHASE_1_2_TABLES:
        checks.add(t, "Phase 1 / 2 table exists", t not in tables, None, "ERROR", "" if t in tables else "run dag_02 and dag_05 first")
    waves = []
    if set(PHASE_1_2_TABLES) <= tables:
        stock = set(con.execute("SELECT DISTINCT SourceBatch FROM FactInventorySnapshot").df().SourceBatch)
        ships = set(con.execute("SELECT DISTINCT SourceBatch FROM FactReplenishment").df().SourceBatch)
        for wave in WAVES:
            if wave not in m.index or wave not in seen.index:
                print(f"{wave}: not streamed yet")
                continue
            ready = wave in stock and wave in ships
            finished = bool(m.upto[wave] >= m.file_rows[wave])
            checks.add("Phase 2", f"{wave} is loaded in the inventory mart", not ready, None,
                       "ERROR" if wave == "baseline" else "WARN",
                       f"{seen.n[wave]:,} readings, " + ("finished" if finished else f"{100 * m.upto[wave] / m.file_rows[wave]:.0f}% streamed")
                       if ready else f"run dag_04 and dag_05 for {wave}; its readings wait until then")
            if not ready:
                break                                        # later waves need this one first
            waves.append({"wave": wave, "finished": finished, "streamed_to": str(seen.streamed_to[wave])})
    con.close()
    checks.finish()
    context["ti"].xcom_push(key="plan", value={"cutoff": cutoff, "waves": waves})
    print(f"Taking everything saved up to {cutoff}: {waves}")


# ══════════════════════════════════════════════
# Task 2: tables, and date keys that dag_02 has shifted
# ══════════════════════════════════════════════
def create_cc_schema(**context):
    checks = Checks("create_cc_schema", context)
    con = duck()
    for sql in DDL:
        con.execute(sql)
    # DuckDB 0.10.0 gives an error on CREATE INDEX IF NOT EXISTS when the index exists, so look first
    have = {r[0] for r in con.execute("SELECT index_name FROM duckdb_indexes()").fetchall()}
    for name, target in UNIQUE.items():
        if name not in have:
            con.execute(f"CREATE UNIQUE INDEX {name} ON {target}")
    for t, sk in (("DimDevice", "DeviceSK"), ("DimVehicle", "VehicleSK")):
        checks.add(t, "one Unknown row (SK 0)", one(con, f"SELECT COUNT(*) FROM {t} WHERE {sk} = 0") != 1)
    for fact, cols in DATE_KEYS.items():
        for sk, day in cols.items():
            stale = f"""FROM {fact} f LEFT JOIN DimDate d ON d.FullDate = f.{day} AND d.DateSK <> 0
                        WHERE f.{sk} <> COALESCE(d.DateSK, 0)"""
            n = one(con, f"SELECT COUNT(*) {stale}")
            if n:
                in_transaction(con, f"""UPDATE {fact} SET {sk} = COALESCE((SELECT d.DateSK FROM DimDate d
                                        WHERE d.FullDate = {fact}.{day} AND d.DateSK <> 0), 0)
                                        WHERE {day} IN (SELECT DISTINCT f.{day} {stale})""")
            checks.add(fact, f"{sk} agrees with DimDate", one(con, f"SELECT COUNT(*) {stale}"), None, "ERROR",
                       f"{n:,} rows re-keyed")
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 3: dimensions
# ══════════════════════════════════════════════
def load_dimensions(**context):
    plan, checks, t0 = get_plan(context), Checks("load_dimensions", context), time.time()
    waves = [x["wave"] for x in plan["waves"]]
    dev = staging('''
        SELECT "DeviceID", MIN("DeviceType") AS "DeviceType", MIN("AssetType") AS "AssetType",
               MIN("SourceStream") AS "SourceStream", MIN("WarehouseID") AS "WarehouseID",
               MIN("StorageZoneID") AS "StorageZoneID", MIN("ShipmentID") AS "ShipmentID",
               CASE WHEN MAX("StorageMaxTempC") <= 8 THEN 'Cold' ELSE 'Ambient' END AS "MonitoredCondition",
               MIN("EventTimestampUTC") AS "FirstSeenUTC", MAX("EventTimestampUTC") AS "LastSeenUTC",
               (ARRAY_AGG("SourceBatch" ORDER BY "EventTimestampUTC"))[1] AS "SourceBatch",
               COUNT(DISTINCT "ShipmentID") + COUNT(DISTINCT "StorageZoneID") AS places
        FROM cc_iot_readings WHERE "LoadedAt" <= CAST(:c AS TIMESTAMPTZ) AND "SourceBatch" = ANY(:w)
        GROUP BY 1 ORDER BY 3 DESC, 1''', c=plan["cutoff"], w=waves)
    checks.add("DimDevice", "every logger sits in one zone or on one shipment", (dev.places != 1).sum(), len(dev))
    con = duck()
    con.register("_dev", dev)
    register_vehicles(con)

    def count(t):
        return one(con, f"SELECT COUNT(*) FROM {t}")

    before = {t: count(t) for t in ("DimStorageZone", "DimDevice", "DimVehicle")}
    lo, hi = COLD_LIMITS
    # same wording as the zones that Phase 2 made
    cold_name = con.execute("SELECT MIN(StorageCondition) FROM DimStorageZone WHERE ZoneType = 'Cold' AND ZoneMaxTempC = ?",
                            [hi]).fetchone()[0] or f"{lo}-{hi} C"
    unknown = one(con, """SELECT COUNT(*) FROM _dev WHERE StorageZoneID IS NOT NULL AND StorageZoneID NOT LIKE '%-COLD-%'
                          AND StorageZoneID NOT IN (SELECT StorageZoneID FROM DimStorageZone)""")
    checks.add("DimStorageZone", "only cold zones are missing in file 04", unknown)
    in_transaction(
        con,
        (f"""INSERT INTO DimStorageZone (StorageZoneSK, StorageZoneID, WarehouseSK, WarehouseID, ZoneType,
                                         StorageCondition, ZoneMinTempC, ZoneMaxTempC, LoadedAt)
             SELECT (SELECT MAX(StorageZoneSK) FROM DimStorageZone) + ROW_NUMBER() OVER (ORDER BY n.StorageZoneID),
                    n.StorageZoneID, w.WarehouseSK, n.WarehouseID, 'Cold', ?, {lo}, {hi}, now()::TIMESTAMP
             FROM (SELECT DISTINCT StorageZoneID, WarehouseID FROM _dev WHERE StorageZoneID LIKE '%-COLD-%') n
             JOIN DimWarehouse w ON w.WarehouseID = n.WarehouseID
             WHERE n.StorageZoneID NOT IN (SELECT StorageZoneID FROM DimStorageZone)""", [cold_name]),
        """INSERT INTO DimDevice
             SELECT (SELECT MAX(DeviceSK) FROM DimDevice) + ROW_NUMBER() OVER (ORDER BY AssetType DESC, DeviceID),
                    DeviceID, DeviceType, AssetType, SourceStream, WarehouseID, StorageZoneID, ShipmentID,
                    MonitoredCondition, FirstSeenUTC, LastSeenUTC, SourceBatch, now()::TIMESTAMP
             FROM _dev WHERE DeviceID NOT IN (SELECT DeviceID FROM DimDevice)""",
        """UPDATE DimDevice SET FirstSeenUTC = n.FirstSeenUTC, LastSeenUTC = n.LastSeenUTC FROM _dev n
             WHERE DimDevice.DeviceID = n.DeviceID
               AND (DimDevice.FirstSeenUTC <> n.FirstSeenUTC OR DimDevice.LastSeenUTC <> n.LastSeenUTC)""",
        """INSERT INTO DimVehicle
             SELECT (SELECT MAX(VehicleSK) FROM DimVehicle) + ROW_NUMBER() OVER (ORDER BY v.VehicleID), v.VehicleID,
                    COALESCE(c.CarrierSK, 0), c.CarrierName, c.TransportMode, v.VehicleType,
                    v.VehicleType = 'Reefer truck', now()::TIMESTAMP
             FROM (SELECT DISTINCT VehicleID, CarrierID, VehicleType FROM _ship_vehicle) v
             LEFT JOIN DimCarrier c ON c.CarrierID = v.CarrierID
             WHERE v.VehicleID NOT IN (SELECT VehicleID FROM DimVehicle)""")
    added = {t: count(t) - n for t, n in before.items()}

    checks.add("DimDevice", "every logger is in the table", one(con, """SELECT COUNT(*) FROM _dev
        WHERE DeviceID NOT IN (SELECT DeviceID FROM DimDevice)"""), len(dev), "ERROR", f"{count('DimDevice') - 1:,} loggers")
    checks.add("DimVehicle", "4 vehicles per carrier, carrier known", one(con, """SELECT COUNT(*) FROM (
        SELECT CarrierSK FROM DimVehicle WHERE VehicleSK <> 0 GROUP BY 1 HAVING COUNT(*) <> 4 OR CarrierSK = 0)"""),
        None, "ERROR", f"{count('DimVehicle') - 1} vehicles")
    for t, key in (("DimDevice", "DeviceID"), ("DimVehicle", "VehicleID"), ("DimStorageZone", "StorageZoneID")):
        checks.add(t, f"{key} unique", one(con, f"SELECT COUNT(*) - COUNT(DISTINCT {key}) FROM {t}"))
    checks.add("DimDevice", "every zone logger finds its zone and warehouse", one(con, f"""SELECT COUNT(*) FROM ({DEVICE_KEYS}) k
        JOIN DimDevice d USING (DeviceSK) WHERE d.AssetType = 'WarehouseZone' AND (k.WarehouseSK = 0 OR k.StorageZoneSK = 0)"""))
    checks.add("DimDevice", "every truck logger finds its vehicle", one(con, f"""SELECT COUNT(*) FROM ({DEVICE_KEYS}) k
        JOIN DimDevice d USING (DeviceSK) WHERE d.AssetType = 'Shipment' AND (k.VehicleSK = 0 OR k.CarrierSK = 0)"""))
    con.close()
    log_load(context, "dimensions", len(dev), sum(added.values()), 0, t0, f"new rows: {added}")
    checks.finish()


# ══════════════════════════════════════════════
# Task 4: FactHourlyThermalExposure
# ══════════════════════════════════════════════
def load_fact_hourly(**context):
    plan, checks, t0 = get_plan(context), Checks("load_fact_hourly", context), time.time()
    con = duck()
    n_in = load_checked_readings(con, plan)
    register_vehicles(con)
    checks.add("limits", "every reading has a usable limit", one(con, """SELECT COUNT(*) FROM _checked
        WHERE lo IS NULL OR hi IS NULL OR max_hum IS NULL OR lo >= hi"""), n_in)
    src = con.execute("SELECT limit_from, COUNT(*) FROM _checked GROUP BY 1 ORDER BY 2 DESC").fetchall()
    checks.add("limits", "where the limits come from", 0, None, "INFO", ", ".join(f"{a}: {b:,}" for a, b in src))
    checks.add("limits", "our breach check differs from the flag in the source", one(con, """SELECT COUNT(*) FROM _checked
        WHERE (t_bad OR h_bad OR s_bad) <> row_flag"""), n_in, "WARN")
    if any(r["Status"] == "FAIL" for r in checks.rows):
        con.close()
        checks.finish()                                      # raises: nothing is inserted

    before = one(con, "SELECT COUNT(*) FROM FactHourlyThermalExposure")
    in_transaction(con, (f"""
        INSERT INTO FactHourlyThermalExposure
        WITH hourly AS (
            SELECT DeviceID, CAST(ts AS DATE) AS day, CAST(EXTRACT(hour FROM ts) AS SMALLINT) AS hr, COUNT(*) AS n,
                   MIN(temp) AS t_min, AVG(temp) AS t_avg, MAX(temp) AS t_max,
                   MIN(hum) AS h_min, AVG(hum) AS h_avg, MAX(hum) AS h_max,
                   MAX(lo) AS lo, MIN(hi) AS hi, MIN(max_hum) AS max_hum,
                   SUM(CASE WHEN t_bad OR h_bad THEN mins ELSE 0 END) AS out_min,
                   SUM(above * mins) AS deg_above, SUM(below * mins) AS deg_below,
                   SUM(t_bad::INT) AS t_cnt, SUM(h_bad::INT) AS h_cnt, SUM(s_bad::INT) AS s_cnt, MAX(shock) AS shock,
                   MIN(SourceBatch) AS wave
            FROM _checked GROUP BY 1, 2, 3 HAVING BOOL_AND(settled)
        )
        SELECT COALESCE(d.DateSK, 0), h.hr, k.DeviceSK, k.WarehouseSK, k.StorageZoneSK, k.VehicleSK, k.CarrierSK,
               h.n, t_min, t_avg, t_max, h_min, h_avg, h_max, lo, hi, max_hum, out_min, deg_above, deg_below,
               t_cnt, h_cnt, s_cnt, shock, h.day, h.wave, ?, now()::TIMESTAMP
        FROM hourly h JOIN ({DEVICE_KEYS}) k ON k.DeviceID = h.DeviceID
        LEFT JOIN DimDate d ON d.FullDate = h.day AND d.DateSK <> 0
        WHERE NOT EXISTS (SELECT 1 FROM FactHourlyThermalExposure f
                          WHERE f.DeviceSK = k.DeviceSK AND f.ExposureDate = h.day AND f.HourOfDay = h.hr)
        ORDER BY h.day, h.hr, k.DeviceSK""", [context["run_id"]]))
    after = one(con, "SELECT COUNT(*) FROM FactHourlyThermalExposure")

    # what is in the table must equal the readings, also for hours of earlier runs
    diff = con.execute("""
        WITH src AS (SELECT k.DeviceSK, CAST(ts AS DATE) AS day, EXTRACT(hour FROM ts) AS hr, COUNT(*) AS n,
                            SUM(CASE WHEN t_bad OR h_bad THEN mins ELSE 0 END) AS out_min, BOOL_AND(settled) AS settled
                     FROM _checked c JOIN DimDevice k USING (DeviceID) GROUP BY 1, 2, 3)
        SELECT COUNT(*) FILTER (WHERE s.settled AND f.DeviceSK IS NULL),
               COUNT(*) FILTER (WHERE f.ReadingCount <> s.n OR f.MinutesOutOfRange <> s.out_min),
               COUNT(*) FILTER (WHERE NOT s.settled), COALESCE(SUM(s.n) FILTER (WHERE NOT s.settled), 0)
        FROM src s LEFT JOIN FactHourlyThermalExposure f
          ON f.DeviceSK = s.DeviceSK AND f.ExposureDate = s.day AND f.HourOfDay = s.hr""").fetchone()
    checks.add("FactHourlyThermalExposure", "every finished hour is in the table", diff[0])
    checks.add("FactHourlyThermalExposure", "reading count and minutes out equal the readings", diff[1], after)
    checks.add("FactHourlyThermalExposure", "hours still open (next run)", 0, None, "INFO", f"{diff[2]:,} hours, {diff[3]:,} readings")
    con.close()
    log_load(context, "FactHourlyThermalExposure", n_in, after - before, before, t0)
    checks.finish()


# ══════════════════════════════════════════════
# Task 5: FactExcursionEvent
# ══════════════════════════════════════════════
def load_fact_excursions(**context):
    plan, checks, t0 = get_plan(context), Checks("load_fact_excursions", context), time.time()
    con = duck()
    n_in = load_checked_readings(con, plan)
    register_vehicles(con)
    # out-of-range readings in a row on one logger = one breach
    con.execute("""
        CREATE TEMP TABLE _breach AS
        WITH runs AS (
            SELECT *, SUM(CASE WHEN (t_bad OR h_bad) THEN 0 ELSE 1 END) OVER (PARTITION BY DeviceID ORDER BY ts) AS run
            FROM _checked
        )
        SELECT DeviceID, run, MIN(ts) AS start_ts, MAX(ts) + to_minutes(CAST(arg_max(mins, ts) AS BIGINT)) AS end_ts,
               SUM(mins) AS mins, COUNT(*) AS n, MAX(GREATEST(above, below)) AS dev,
               CASE WHEN BOOL_OR(t_bad) AND BOOL_OR(h_bad) THEN 'Temp + Humidity'
                    WHEN BOOL_OR(t_bad) THEN 'Temperature' ELSE 'Humidity' END AS kind,
               MIN(ShipmentID) AS ShipmentID, MIN(StorageZoneID) AS StorageZoneID, MIN(TestBreachID) AS TestBreachID,
               arg_min(SourceBatch, ts) AS wave,
               -- over: a good reading came after it, or the truck has arrived
               BOOL_AND(settled) AND (arg_max(COALESCE(next_ts, TIMESTAMP '1900-01-01'), ts) > TIMESTAMP '1900-01-01'
                                      OR MIN(AssetType) = 'Shipment') AS is_over
        FROM runs WHERE t_bad OR h_bad GROUP BY 1, 2""")
    before = one(con, "SELECT COUNT(*) FROM FactExcursionEvent")
    in_transaction(con, (f"""
        INSERT INTO FactExcursionEvent
        WITH zone_value AS (
            SELECT z.StorageZoneID, i.SnapshotDate, SUM(i.InventoryValuePKR) AS pkr
            FROM FactInventorySnapshot i JOIN DimStorageZone z USING (StorageZoneSK) GROUP BY 1, 2
        ), truck_value AS (
            SELECT r.ShipmentID, SUM(r.ShippedQuantityPacks * COALESCE(b.CostPerReleasedPackPKR, m.UnitCostPKR)) AS pkr
            FROM FactReplenishment r
            LEFT JOIN DimProductionBatch b ON b.BatchSK = r.BatchSK AND b.BatchSK <> 0
            LEFT JOIN DimMedicine m ON m.MedicineID = r.MedicineID AND m.IsCurrent
            GROUP BY 1
        )
        SELECT (SELECT COALESCE(MAX(ExcursionEventSK), 0) FROM FactExcursionEvent)
                 + ROW_NUMBER() OVER (ORDER BY b.start_ts, k.DeviceSK),
               COALESCE(d.DateSK, 0), k.DeviceSK, k.WarehouseSK, k.StorageZoneSK, k.VehicleSK, k.CarrierSK,
               b.start_ts, b.end_ts, b.mins, b.n, b.dev,
               -- a zone of file 04 that was empty that day: 0. A zone that file 04 does not have: NULL, we cannot tell
               COALESCE(zv.pkr, tv.pkr, CASE WHEN k.StorageZoneSK IN (SELECT StorageZoneSK FROM FactInventorySnapshot) THEN 0 END),
               b.kind, b.ShipmentID, b.TestBreachID,
               CAST(b.start_ts AS DATE), b.wave, ?, now()::TIMESTAMP
        FROM _breach b JOIN ({DEVICE_KEYS}) k ON k.DeviceID = b.DeviceID
        LEFT JOIN DimDate d ON d.FullDate = CAST(b.start_ts AS DATE) AND d.DateSK <> 0
        LEFT JOIN zone_value zv ON zv.StorageZoneID = b.StorageZoneID AND zv.SnapshotDate = CAST(b.start_ts AS DATE)
        LEFT JOIN truck_value tv ON tv.ShipmentID = b.ShipmentID
        WHERE b.is_over AND NOT EXISTS (SELECT 1 FROM FactExcursionEvent f
                                        WHERE f.DeviceSK = k.DeviceSK AND f.StartTimeUTC = b.start_ts)
        ORDER BY b.start_ts, k.DeviceSK""", [context["run_id"]]))
    after = one(con, "SELECT COUNT(*) FROM FactExcursionEvent")

    still = one(con, "SELECT COUNT(*) FROM _breach WHERE NOT is_over")
    checks.add("FactExcursionEvent", "breaches still going on (next run)", 0, None, "INFO", f"{still}")
    checks.add("FactExcursionEvent", "table equals the breaches in the readings", one(con, """
        SELECT COUNT(*) FROM (SELECT DeviceSK, start_ts, end_ts, mins, n FROM _breach JOIN DimDevice USING (DeviceID) WHERE is_over) b
        FULL JOIN FactExcursionEvent f ON f.DeviceSK = b.DeviceSK AND f.StartTimeUTC = b.start_ts
        WHERE f.DeviceSK IS NULL OR b.DeviceSK IS NULL OR f.EndTimeUTC <> b.end_ts OR f.DurationMinutes <> b.mins
           OR f.ReadingCount <> b.n"""), after)
    # hourly minutes = breach minutes + minutes of breaches that are not over
    open_min = one(con, """SELECT SUM(c.mins) FROM _checked c JOIN _breach b ON b.DeviceID = c.DeviceID AND c.ts BETWEEN b.start_ts AND b.end_ts
                           WHERE NOT b.is_over AND (c.t_bad OR c.h_bad) AND EXISTS (
                               SELECT 1 FROM FactHourlyThermalExposure f JOIN DimDevice d USING (DeviceSK) WHERE d.DeviceID = c.DeviceID
                               AND f.ExposureDate = CAST(c.ts AS DATE) AND f.HourOfDay = EXTRACT(hour FROM c.ts))""")
    a = one(con, "SELECT SUM(MinutesOutOfRange) FROM FactHourlyThermalExposure")
    b = one(con, "SELECT SUM(DurationMinutes) FROM FactExcursionEvent")
    checks.add("FactExcursionEvent", "minutes add up to the hourly table", abs(a - b - open_min), None, "ERROR",
               f"hourly {a:,} = breaches {b:,} + still going on {open_min:,}")
    con.close()
    log_load(context, "FactExcursionEvent", n_in, after - before, before, t0)
    checks.finish()


# ══════════════════════════════════════════════
# Task 6: FactShipmentColdChain
# ══════════════════════════════════════════════
def load_fact_shipments(**context):
    plan, checks, t0 = get_plan(context), Checks("load_fact_shipments", context), time.time()
    con = duck()
    w = pd.DataFrame(plan["waves"])
    w["streamed_to"] = pd.to_datetime(w.streamed_to)
    con.register("_waves", w)
    register_vehicles(con)
    before = one(con, "SELECT COUNT(*) FROM FactShipmentColdChain")
    con.execute(f"""
        CREATE TEMP TABLE _ship AS
        WITH lines AS (
            SELECT r.*, p.OnTimeDeliveryFlag = 'Y' AS on_time, p.InFullDeliveryFlag = 'Y' AS in_full, p.OTIFFlag = 'Y' AS otif,
                   -- the line that explains the shipment: failed OTIF first, then one with a reason
                   ROW_NUMBER() OVER (PARTITION BY ShipmentID ORDER BY (p.OTIFFlag = 'Y')::INT,
                                      (p.DeliveryExceptionReason = 'None')::INT, ShipmentLineNumber) AS pick
            FROM FactReplenishment r JOIN DimDeliveryProfile p USING (DeliveryProfileSK)
        )
        SELECT ShipmentID, MIN(DispatchDate) AS dispatched, MIN(PromisedDeliveryDate) AS promised, MAX(ActualDeliveryDate) AS delivered,
               MIN(CarrierSK) AS CarrierSK, MIN(WarehouseSK) AS WarehouseSK, MAX(DeliveryProfileSK) FILTER (WHERE pick = 1) AS profile,
               SUM(ShippedQuantityPacks) AS shipped, SUM(ReceivedQuantityPacks) AS received, SUM(DamagedQuantityPacks) AS damaged,
               SUM(ShortQuantityPacks) AS short, MAX(DistanceMiles) AS miles, MAX(TransitHours) AS transit, SUM(FreightCostPKR) AS freight,
               BOOL_AND(on_time)::INT AS on_time, BOOL_AND(in_full)::INT AS in_full, BOOL_AND(otif)::INT AS otif,
               arg_min(SSCC18, ShipmentLineNumber) AS sscc, arg_min(SealNumber, ShipmentLineNumber) AS seal, l.SourceBatch AS wave,
               COUNT(DISTINCT CarrierSK) + COUNT(DISTINCT WarehouseSK) + COUNT(DISTINCT DispatchDate) + COUNT(DISTINCT DistanceMiles)
                 + COUNT(DISTINCT ActualDeliveryDate) + COUNT(DISTINCT PromisedDeliveryDate) AS distinct_values,
               BOOL_OR(w.finished) OR MAX(ActualDeliveryDate) + INTERVAL {60 + SETTLE_MIN} MINUTE <= MAX(w.streamed_to) AS ready
        FROM lines l JOIN _waves w ON w.wave = l.SourceBatch GROUP BY ShipmentID, l.SourceBatch""")
    checks.add("FactShipmentColdChain", "lines of a shipment share carrier, route and dates",
               one(con, "SELECT COUNT(*) FROM _ship WHERE distinct_values <> 6"))
    if checks.rows[-1]["Status"] == "FAIL":
        con.close()
        checks.finish()
    in_transaction(con, ("""
        INSERT INTO FactShipmentColdChain
        WITH sensor AS (
            SELECT DeviceSK, SUM(ReadingCount) AS n, SUM(MinutesOutOfRange) AS out_min, MAX(MaxTempC) AS t_max, MIN(MinTempC) AS t_min,
                   MAX(MaxShockG) AS shock, SUM(ShockEventCount) AS shocks
            FROM FactHourlyThermalExposure WHERE VehicleSK <> 0 GROUP BY 1
        )
        SELECT (SELECT COALESCE(MAX(ShipmentColdChainSK), 0) FROM FactShipmentColdChain)
                 + ROW_NUMBER() OVER (ORDER BY s.dispatched, s.ShipmentID),
               COALESCE(d1.DateSK, 0), COALESCE(d2.DateSK, 0), COALESCE(d3.DateSK, 0), s.CarrierSK, COALESCE(v.VehicleSK, 0),
               s.WarehouseSK, COALESCE(d.DeviceSK, 0), s.profile, shipped, received, damaged, short, miles, transit,
               date_diff('minute', d.FirstSeenUTC, d.LastSeenUTC), freight, freight / NULLIF(shipped, 0), freight / NULLIF(miles, 0),
               on_time, in_full, otif, CASE WHEN x.n IS NOT NULL THEN (otif = 1 AND x.out_min = 0)::INT END,
               date_diff('day', promised, delivered), COALESCE(x.n, 0), x.out_min, x.t_max, x.t_min, x.shock, x.shocks,
               CASE WHEN x.n IS NOT NULL THEN (x.out_min > 0)::INT END, (x.n IS NOT NULL)::INT, s.ShipmentID, sscc, seal,
               dispatched, promised, delivered, s.wave, ?, now()::TIMESTAMP
        FROM _ship s
        LEFT JOIN DimDevice d ON d.ShipmentID = s.ShipmentID
        LEFT JOIN sensor x ON x.DeviceSK = d.DeviceSK
        LEFT JOIN _ship_vehicle sv ON sv.ShipmentID = s.ShipmentID
        LEFT JOIN DimVehicle v ON v.VehicleID = sv.VehicleID
        LEFT JOIN DimDate d1 ON d1.FullDate = s.dispatched AND d1.DateSK <> 0
        LEFT JOIN DimDate d2 ON d2.FullDate = s.promised AND d2.DateSK <> 0
        LEFT JOIN DimDate d3 ON d3.FullDate = s.delivered AND d3.DateSK <> 0
        WHERE s.ready AND NOT EXISTS (SELECT 1 FROM FactShipmentColdChain f WHERE f.ShipmentID = s.ShipmentID)
        ORDER BY s.dispatched, s.ShipmentID""", [context["run_id"]]))
    after = one(con, "SELECT COUNT(*) FROM FactShipmentColdChain")
    r = con.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE NOT ready) FROM _ship").fetchone()
    checks.add("FactShipmentColdChain", "every delivered shipment is in the table", abs(r[0] - r[1] - after), after)
    checks.add("FactShipmentColdChain", "shipments still on the road (next run)", 0, None, "INFO", f"{r[1]}")
    bad = con.execute("""
        SELECT COUNT(*) FILTER (WHERE f.ShippedQuantityPacks <> r.p OR ABS(f.FreightCostPKR - r.c) > 0.01), COUNT(*)
        FROM FactShipmentColdChain f JOIN (SELECT ShipmentID, SUM(ShippedQuantityPacks) AS p, SUM(FreightCostPKR) AS c
                                           FROM FactReplenishment GROUP BY 1) r USING (ShipmentID)""").fetchone()
    checks.add("FactShipmentColdChain", "packs and freight equal FactReplenishment", bad[0], bad[1])
    con.close()
    log_load(context, "FactShipmentColdChain", r[0], after - before, before, t0)
    checks.finish()


# ══════════════════════════════════════════════
# Task 7: checks on the finished mart (read only)
# ══════════════════════════════════════════════
def dq_checks(**context):
    checks, con = Checks("dq_checks", context), duck(read_only=True)
    pk = {"WarehouseSK": "DimWarehouse", "StorageZoneSK": "DimStorageZone", "VehicleSK": "DimVehicle", "CarrierSK": "DimCarrier",
          "DeviceSK": "DimDevice", "DeliveryProfileSK": "DimDeliveryProfile"}
    fks = {"FactHourlyThermalExposure": ["DeviceSK", "WarehouseSK", "StorageZoneSK", "VehicleSK", "CarrierSK"],
           "FactExcursionEvent": ["DeviceSK", "WarehouseSK", "StorageZoneSK", "VehicleSK", "CarrierSK"],
           "FactShipmentColdChain": ["DeviceSK", "WarehouseSK", "VehicleSK", "CarrierSK", "DeliveryProfileSK"]}
    for fact, cols in fks.items():
        lost = {c: one(con, f"SELECT COUNT(*) FROM {fact} WHERE {c} NOT IN (SELECT {c} FROM {pk[c]})") for c in cols}
        checks.add(fact, "every key exists in its dimension", sum(lost.values()), None, "ERROR", {k: v for k, v in lost.items() if v} or "")
        for sk, day in DATE_KEYS[fact].items():
            checks.add(fact, f"{sk} points at the right day", one(con, f"""SELECT COUNT(*) FROM {fact} f
                LEFT JOIN DimDate d ON d.DateSK = f.{sk} WHERE f.{sk} <> 0 AND d.FullDate IS DISTINCT FROM f.{day}"""))
            checks.add(fact, f"{sk}: day not in DimDate (key 0, real date kept)",
                       one(con, f"SELECT COUNT(*) FROM {fact} WHERE {sk} = 0"), None, "WARN")
    rules = [
        ("FactHourlyThermalExposure", "place is a zone or a vehicle, never both",
         "(StorageZoneSK = 0) = (VehicleSK = 0) OR (StorageZoneSK = 0) <> (WarehouseSK = 0) OR (VehicleSK = 0) <> (CarrierSK = 0)"),
        ("FactHourlyThermalExposure", "min <= average <= max", "NOT (MinTempC <= AvgTempC AND AvgTempC <= MaxTempC AND "
         "MinHumidityPct <= AvgHumidityPct AND AvgHumidityPct <= MaxHumidityPct)"),
        ("FactHourlyThermalExposure", "minutes out only with a breach",
         "(MinutesOutOfRange > 0) <> (TempBreachCount + HumidityBreachCount > 0)"),
        ("FactHourlyThermalExposure", "degree-minutes agree with the limits",
         "(DegreeMinutesAboveMax > 0) <> (MaxTempC > AppliedMaxTempC) OR (DegreeMinutesBelowMin > 0) <> (MinTempC < AppliedMinTempC)"),
        ("FactHourlyThermalExposure", "values are possible", "HourOfDay NOT BETWEEN 0 AND 23 OR ReadingCount < 1 OR MinutesOutOfRange < 0"),
        ("FactExcursionEvent", "ends after it starts, lasts more than 0 minutes", "EndTimeUTC <= StartTimeUTC OR DurationMinutes <= 0"),
        ("FactExcursionEvent", "deviation agrees with the breach type", "(BreachType = 'Humidity') <> (MaxTempDeviationC = 0)"),
        ("FactExcursionEvent", "every truck breach has a stock value", "VehicleSK <> 0 AND COALESCE(StockValueAtRiskPKR, 0) <= 0"),
        ("FactShipmentColdChain", "OTIF = on time and in full", "OTIFFlag <> OnTimeFlag * InFullFlag"),
        ("FactShipmentColdChain", "OTIF + in-spec follows from the other flags",
         "OTIFInSpecFlag IS DISTINCT FROM CASE WHEN HasLoggerFlag = 1 THEN OTIFFlag * (1 - ColdChainExcursionFlag) END"),
        ("FactShipmentColdChain", "carrier of the vehicle = carrier of the shipment",
         "CarrierSK <> (SELECT v.CarrierSK FROM DimVehicle v WHERE v.VehicleSK = FactShipmentColdChain.VehicleSK)"),
        ("FactShipmentColdChain", "packs, miles and freight above 0", "ShippedQuantityPacks <= 0 OR DistanceMiles <= 0 OR FreightCostPKR <= 0"),
    ]
    for t, name, wrong in rules:
        checks.add(t, name, one(con, f"SELECT COUNT(*) FROM {t} WHERE {wrong}"))
    checks.add("FactShipmentColdChain", "excursion minutes = the truck breaches of that shipment", one(con, """
        SELECT COUNT(*) FROM FactShipmentColdChain s LEFT JOIN (SELECT ShipmentID, SUM(DurationMinutes) AS m FROM FactExcursionEvent
        GROUP BY 1) e USING (ShipmentID) WHERE COALESCE(s.ExcursionMinutes, 0) <> COALESCE(e.m, 0)"""))

    for wave, a, b, c, d, e in con.execute("""
            SELECT s.SourceBatch, COUNT(*), 100.0 * AVG(OTIFFlag), 100.0 * AVG(OTIFInSpecFlag), SUM(FreightCostPKR) / SUM(ShippedQuantityPacks),
                   SUM(FreightCostPKR) / SUM(DistanceMiles) FROM FactShipmentColdChain s GROUP BY 1 ORDER BY 1""").fetchall():
        n, t = con.execute("SELECT COUNT(*), COUNT(TestBreachID) FROM FactExcursionEvent WHERE SourceBatch = ?", [wave]).fetchone()
        checks.add("KPI preview", wave, 0, None, "INFO", f"{a:,} shipments, OTIF {b:.1f}%, OTIF + in-spec {c or 0:.1f}%, freight PKR {d:.2f} "
                   f"per pack and {e:,.2f} per mile, {n} breaches ({t} are test breaches)")
    con.close()
    checks.finish()


# ──────────────────────────────────────────────
# DAG
# ──────────────────────────────────────────────
dag = DAG(
    dag_id="dag_08_cc_transform",
    default_args={"owner": "clarity_pharma", "retries": 1, "retry_delay": timedelta(minutes=1)},
    description="CC: sensor readings in PostgreSQL -> cold chain star schema in DuckDB (insert only)",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["cc", "transform", "duckdb", "star_schema"],
)

previous = None
for fn in (check_inputs, create_cc_schema, load_dimensions, load_fact_hourly, load_fact_excursions,
           load_fact_shipments, dq_checks):           # DuckDB has one writer, so one after another
    task = PythonOperator(task_id=fn.__name__, python_callable=fn, dag=dag)
    if previous:
        previous >> task
    previous = task
