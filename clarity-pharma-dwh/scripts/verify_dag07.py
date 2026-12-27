"""
Phase 3 (CC) - Step 2: verify what dag_07 loaded (READ ONLY)
============================================================
Compares PostgreSQL with the files in data/cc/. It changes nothing and can run
at any time, also while the stream is still going: it checks the rows that
should be there so far.

    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag07.py
"""

import os
import sys

import pandas as pd
from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cc_source_checks import DIRTY_FILE, IOT_FILE, TEST_FILE, WAVES, read_iot, reject_reasons, typed  # noqa: E402

CC_DIR = os.path.join(sys.argv[1] if len(sys.argv) > 1 else "/opt/airflow/data", "cc")
CONN = os.environ.get("STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
passed = failed = 0


def check(name, ok, detail=""):
    global passed, failed
    passed, failed = passed + bool(ok), failed + (not ok)
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))


engine = create_engine(CONN)
with engine.connect() as con:
    con.execute(text("SET TRANSACTION READ ONLY"))

    def q(sql, **p):
        return pd.read_sql(text(sql), con, params=p)

    if q("SELECT to_regclass('public.cc_stream_metrics') AS t").t[0] is None:
        print("dag_07 has not run yet: switch on dag_07_cc_stream in the Airflow UI and wait 2 minutes.")
        sys.exit(1)
    metrics = q('SELECT * FROM cc_stream_metrics ORDER BY "Wave", "FromRow"')
    finished = 0
    for wave in WAVES:
        m = metrics[metrics.Wave == wave]
        print(f"\n=== {wave} ===")
        if m.empty:
            print("  not started yet")
            continue
        upto, total = int(m.ToRow.max()), int(m.FileRows.max())
        finished += upto == total
        print(f"  {upto:,} of {total:,} rows after {len(m)} runs ({100 * upto / total:.0f}%)")
        full = read_iot(os.path.join(CC_DIR, wave, IOT_FILE))
        raw = full.iloc[:upto]
        reason = reject_reasons(raw)
        good = typed(raw[reason == ""])
        check("file still has the same number of rows", len(full) == total)
        check("chunks follow each other without gaps",
              (m.FromRow.to_numpy()[1:] == m.ToRow.to_numpy()[:-1]).all() and m.FromRow.iloc[0] == 0)

        db = q('SELECT * FROM cc_iot_readings WHERE "SourceBatch" = :w', w=wave).set_index("SensorReadingID")
        check("loaded readings = good rows in the file", len(db) == len(good), f"{len(db):,}")
        j = good.set_index("SensorReadingID").join(db, rsuffix="_db", how="left")
        same = ["DeviceID", "EventTimestampUTC", "TemperatureC", "RelativeHumidityPct", "ShockG",
                "ThresholdBreachFlag", "DataLatencySeconds", "StorageMaxTempC"]
        wrong = {c: int((j[c] != j[c + "_db"]).sum()) for c in same}
        check(f"values equal the file ({len(same)} columns, every row)", sum(wrong.values()) == 0,
              str({k: v for k, v in wrong.items() if v} or ""))

        rej = q('SELECT "Reason" FROM rejected_rows WHERE "TableName" = \'cc_iot_readings\' AND "BatchFolder" = :w', w=wave)
        want = reason[reason != ""].value_counts().to_dict()
        check("rejected rows and reasons match the file", rej.Reason.value_counts().to_dict() == want, str(want or "none"))
        truck = db[db.AssetType == "Shipment"]
        check("every truck reading has a vehicle and carrier", truck[["VehicleID", "CarrierID"]].notna().all().all(),
              f"{truck.VehicleID.nunique()} vehicles")
        check("zone readings have no vehicle", db[db.AssetType != "Shipment"].VehicleID.isna().all())

        if wave != "baseline":
            t = pd.read_csv(os.path.join(CC_DIR, wave, TEST_FILE), parse_dates=["StartTimeUTC", "EndTimeUTC"])
            got = db.TestBreachID.value_counts()
            due = {}
            for x in t.itertuples():
                n = int((good.DeviceID.eq(x.DeviceID) & good.EventTimestampUTC.ge(x.StartTimeUTC)
                         & good.EventTimestampUTC.lt(x.EndTimeUTC)).sum())
                if n:
                    due[x.TestBreachID] = n
            check("test breaches are labelled", got.to_dict() == due, f"{len(due)} of {len(t)} have arrived")
            hot = truck[(truck.TemperatureBreachFlag == "Y") | (truck.HumidityBreachFlag == "Y")]
            check("every truck breach is a test breach", hot.TestBreachID.notna().all(), f"{len(hot)} readings")
            if upto == total:
                d = pd.read_csv(os.path.join(CC_DIR, wave, DIRTY_FILE))
                check("rejected rows = _dirty_rows.csv", len(d) == len(rej), f"{len(d):,}")
        b = metrics[metrics.Wave == wave]
        print(f"  info: {b.EventsPerSec.mean():,.0f} events/sec on average, latency {b.AvgLatencySec.mean():.0f} s, "
              f"breach readings {int(b.TempBreaches.sum()):,} temperature / {int(b.HumidityBreaches.sum()):,} humidity")

print(f"\nRESULT: {'PASS' if failed == 0 else 'FAIL'} ({passed} passed, {failed} failed), "
      f"{finished} of {len(WAVES)} waves finished")
sys.exit(1 if failed else 0)
