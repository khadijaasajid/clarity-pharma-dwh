"""
Phase 3 (CC) - Step 4: verify what dag_08 built (READ ONLY)
===========================================================
Works the cold chain tables out a second time, in another way (pandas, from the
readings in PostgreSQL), and compares them with DuckDB. It changes nothing.
It can run while dag_07 is still streaming: hours, breaches and shipments that
are not finished yet are counted, not treated as an error.

    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag08.py
"""

import os
import sys

import duckdb
import pandas as pd
from sqlalchemy import create_engine, text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cc_source_checks import SHOCK_LIMIT_G, find_breaches  # noqa: E402

DUCKDB_PATH = sys.argv[1] if len(sys.argv) > 1 else "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
CONN = os.environ.get("STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
# known results of the baseline files: hours, breaches, shipments, shipments without a logger,
# breaches in zones that file 04 does not have
BASELINE = {"hours": 260833, "breaches": 777, "shipments": 897, "no logger": 30, "no stock data": 408}
passed = failed = 0


def check(name, ok, detail=""):
    global passed, failed
    passed, failed = passed + bool(ok), failed + (not ok)
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  {detail}" if detail != "" else ""))


try:
    duck = duckdb.connect(DUCKDB_PATH, read_only=True)
except Exception as e:
    print(f"Cannot open DuckDB ({e}). Is a DAG still running? Try again when it has finished.")
    sys.exit(1)
FACTS = ["FactHourlyThermalExposure", "FactExcursionEvent", "FactShipmentColdChain"]
missing = set(FACTS) - set(duck.execute("SELECT table_name FROM information_schema.tables").df().table_name)
if missing:
    print(f"Not in DuckDB yet: {sorted(missing)}. Run dag_08_cc_transform first.")
    sys.exit(1)


def dq(sql):
    return duck.execute(sql).df()


def one(sql):
    return duck.execute(sql).fetchone()[0]


hourly = dq("""SELECT f.*, d.DeviceID, d.AssetType FROM FactHourlyThermalExposure f JOIN DimDevice d USING (DeviceSK)""")
events = dq("SELECT e.*, d.DeviceID FROM FactExcursionEvent e JOIN DimDevice d USING (DeviceSK)")
ships = dq("SELECT * FROM FactShipmentColdChain")
waves = sorted(hourly.SourceBatch.unique())

with create_engine(CONN).connect() as con:
    con.execute(text("SET TRANSACTION READ ONLY"))

    def q(sql, **p):
        return pd.read_sql(text(sql), con, params=p)

    r = q('SELECT "DeviceID", "AssetType", "ShipmentID", "EventTimestampUTC", "TemperatureC", "RelativeHumidityPct", "ShockG", '
          '"StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct", "SourceBatch" FROM cc_iot_readings '
          'WHERE "SourceBatch" = ANY(:w)', w=waves)
    m = q('SELECT "Wave", MAX("ToRow") AS upto, MAX("FileRows") AS total, MAX("LoadedAt") AT TIME ZONE \'UTC\' AS last '
          'FROM cc_stream_metrics GROUP BY 1').set_index("Wave")
    lines = q('SELECT "ShipmentID", "ShippedQuantityPacks", "FreightCostUSD", "OTIFFlag", "SourceBatch" FROM inv_deliveries '
              'WHERE "SourceBatch" = ANY(:w)', w=waves)
    tests = q('SELECT * FROM cc_test_breaches WHERE "Wave" = ANY(:w)', w=waves)

print("\n=== Dimensions ===")
for t, sk, key in (("DimDevice", "DeviceSK", "DeviceID"), ("DimVehicle", "VehicleSK", "VehicleID"),
                   ("DimStorageZone", "StorageZoneSK", "StorageZoneID")):
    n, a, b, zero = duck.execute(f"SELECT COUNT(*), COUNT(DISTINCT {sk}), COUNT(DISTINCT {key}), COUNT(*) FILTER (WHERE {sk} = 0) "
                                 f"FROM {t}").fetchone()
    check(f"{t}: keys unique, one Unknown row", n == a == b and zero == 1, f"{n - 1:,} rows")
check("every logger with a table row is in the readings", set(hourly.DeviceID) <= set(r.DeviceID), f"{hourly.DeviceID.nunique():,} loggers")
check("24 zone loggers, each with a zone", one("""SELECT COUNT(*) FROM DimDevice d JOIN DimStorageZone z USING (StorageZoneID)
      WHERE d.AssetType = 'WarehouseZone' AND z.StorageZoneSK <> 0""") == 24)
check("20 vehicles, 4 per carrier", one("SELECT COUNT(*) FROM DimVehicle WHERE VehicleSK <> 0") == 20
      and one("SELECT COUNT(DISTINCT CarrierSK) FROM DimVehicle WHERE VehicleSK <> 0") == 5)

print("\n=== FactHourlyThermalExposure ===")
r["day"], r["hr"] = r.EventTimestampUTC.dt.normalize(), r.EventTimestampUTC.dt.hour
r["t"] = (r.TemperatureC > r.StorageMaxTempC) | (r.TemperatureC < r.StorageMinTempC)
r["h"] = r.RelativeHumidityPct > r.MaxHumidityPct
r["s"] = r.ShockG > SHOCK_LIMIT_G
mine = r.groupby(["DeviceID", "day", "hr"]).agg(n=("t", "size"), t_min=("TemperatureC", "min"), t_max=("TemperatureC", "max"),
                                                h_max=("RelativeHumidityPct", "max"), t=("t", "sum"), h=("h", "sum"), s=("s", "sum"),
                                                wave=("SourceBatch", "min")).reset_index()
hourly["day"] = pd.to_datetime(hourly.ExposureDate)
j = mine.merge(hourly, left_on=["DeviceID", "day", "hr"], right_on=["DeviceID", "day", "HourOfDay"], how="outer", indicator=True)
both = j[j._merge == "both"]
check("one row per logger per hour", not hourly.duplicated(["DeviceID", "day", "HourOfDay"]).any(), f"{len(hourly):,} rows")
check("no hour without readings", not (j._merge == "right_only").any())
waiting = j[j._merge == "left_only"]
newest = r.groupby("SourceBatch").EventTimestampUTC.max()
done = {w: bool(m.upto[w] >= m.total[w]) for w in waves}
for w in waves:
    late = waiting[waiting.wave == w]
    old = late[late.day + pd.to_timedelta(late.hr, unit="h") < newest[w] - pd.Timedelta(hours=7)]
    if len(old):
        check(f"{w}: no finished hour is missing", False, f"{len(old):,} missing. If dag_07 has loaded more since, run dag_08 again")
    else:
        check(f"{w}: no finished hour is missing", True, f"{int((hourly.SourceBatch == w).sum()):,} hours"
              + (f", {len(late)} still open" if len(late) else ""))
wrong = {a: int((both[a] - both[b].astype(float)).abs().gt(0.001).sum()) for a, b in (
    ("n", "ReadingCount"), ("t_min", "MinTempC"), ("t_max", "MaxTempC"), ("h_max", "MaxHumidityPct"),
    ("t", "TempBreachCount"), ("h", "HumidityBreachCount"), ("s", "ShockEventCount"))}
check("counts, temperatures, breaches and shocks equal the readings", sum(wrong.values()) == 0, {k: v for k, v in wrong.items() if v} or "")

print("\n=== FactExcursionEvent ===")
b = find_breaches(r.rename(columns=str))
k = b.merge(events, on=["DeviceID", "StartTimeUTC"], how="outer", suffixes=("", "_db"), indicator=True)
same = k[k._merge == "both"]
check("one row per breach", not events.duplicated(["DeviceID", "StartTimeUTC"]).any(), f"{len(events):,} breaches")
check("every breach in the table is in the readings", not (k._merge == "right_only").any())
gone = k[k._merge == "left_only"]
last = gone.EndTimeUTC.max() if len(gone) else None
check("no finished breach is missing", gone.empty or last > newest.max() - pd.Timedelta(hours=7), f"{len(gone)} still going on" if len(gone) else "")
check("end time, minutes, readings and deviation agree", (same.EndTimeUTC == same.EndTimeUTC_db).all()
      and (same.DurationMinutes == same.DurationMinutes_db).all() and (same.ReadingCount == same.ReadingCount_db).all()
      and (same.MaxTempDeviationC - same.MaxTempDeviationC_db.astype(float)).abs().lt(0.001).all())
due = tests[tests.EndTimeUTC < tests.Wave.map(newest) - pd.Timedelta(hours=7)]
found = due.merge(events, on=["TestBreachID", "DeviceID", "StartTimeUTC", "EndTimeUTC"])
check("test breaches: all found and labelled", len(found) == len(due) and events.TestBreachID.nunique() >= len(due),
      f"{len(due)} of {len(tests)} streamed so far" if len(due) < len(tests) else f"{len(due)}")
check("truck breaches have a stock value", (events[events.VehicleSK != 0].StockValueAtRiskPKR > 0).all())

print("\n=== FactShipmentColdChain ===")
g = lines.groupby("ShipmentID").agg(p=("ShippedQuantityPacks", "sum"), f=("FreightCostUSD", "sum"),
                                    otif=("OTIFFlag", lambda x: x.astype(str).str.upper().isin(["Y", "1", "TRUE"]).all()))
s = ships.set_index("ShipmentID").join(g, how="left")
check("one row per shipment", ships.ShipmentID.is_unique, f"{len(ships):,} shipments")
for w in waves:
    n, want = int((ships.SourceBatch == w).sum()), lines[lines.SourceBatch == w].ShipmentID.nunique()
    check(f"{w}: shipments", n == want or not done[w] and n < want, f"{n} of {want}" + ("" if done[w] else " so far (still streaming)"))
check("packs, freight (USD x 280) and OTIF equal file 03", (s.ShippedQuantityPacks == s.p).all()
      and (s.FreightCostPKR.astype(float) - s.f.astype(float) * 280).abs().lt(0.02).all() and (s.OTIFFlag == s.otif.astype(int)).all())
truck = r[r.AssetType == "Shipment"].groupby("ShipmentID").agg(n=("t", "size"), hot=("TemperatureC", "max"), s=("s", "sum"),
                                                               a=("EventTimestampUTC", "min"), z=("EventTimestampUTC", "max"))
t = ships.set_index("ShipmentID").join(truck)
has = t[t.HasLoggerFlag == 1]
check("logger flag, readings, peak temperature, shocks and minutes agree",
      (t.n.notna() == (t.HasLoggerFlag == 1)).all() and (has.ReadingCount == has.n).all() and (has.MaxTempC - has.hot).abs().lt(0.001).all()
      and (has.ShockEventCount == has.s).all() and (has.ActualTransitMinutes == (has.z - has.a).dt.total_seconds() / 60).all())
check("OTIF + in-spec is empty without a logger", t[t.HasLoggerFlag == 0].OTIFInSpecFlag.isna().all() and has.OTIFInSpecFlag.notna().all())

print("\n=== Keys and totals ===")
for f in FACTS:
    day = {"FactHourlyThermalExposure": ["Exposure"], "FactExcursionEvent": ["Start"],
           "FactShipmentColdChain": ["Dispatch", "PromisedDelivery", "ActualDelivery"]}[f]
    bad = sum(one(f"SELECT COUNT(*) FROM {f} f LEFT JOIN DimDate d ON d.DateSK = f.{x}DateSK "
                  f"WHERE d.FullDate IS DISTINCT FROM f.{x}Date") for x in day)
    check(f"{f}: date keys point at the right day", bad == 0, f"{bad:,} wrong: run dag_08 again (dag_02 has run since)" if bad else "")
base = {"hours": int((hourly.SourceBatch == "baseline").sum()), "breaches": int((events.SourceBatch == "baseline").sum()),
        "shipments": int((ships.SourceBatch == "baseline").sum()),
        "no logger": int(((ships.SourceBatch == "baseline") & (ships.HasLoggerFlag == 0)).sum()),
        "no stock data": int(((events.SourceBatch == "baseline") & events.StockValueAtRiskPKR.isna()).sum())}
check("baseline gives the numbers in the workbook", base == BASELINE, base)

print("\n=== What Power BI will show ===")
print(dq("""SELECT c.CarrierName, c.TransportMode, COUNT(*) AS Shipments, ROUND(100.0 * AVG(OTIFFlag), 1) AS OTIF_pct,
                   ROUND(100.0 * AVG(OTIFInSpecFlag), 1) AS OTIF_in_spec_pct,
                   ROUND(SUM(FreightCostPKR) / SUM(ShippedQuantityPacks), 2) AS PKR_per_pack,
                   ROUND(SUM(FreightCostPKR) / SUM(DistanceMiles), 2) AS PKR_per_mile, SUM(ColdChainExcursionFlag)::INT AS With_breach
            FROM FactShipmentColdChain f JOIN DimCarrier c USING (CarrierSK) GROUP BY 1, 2 ORDER BY OTIF_pct DESC""").to_string(index=False))
print(f"\nRESULT: {'PASS' if failed == 0 else 'FAIL'} ({passed} passed, {failed} failed), waves in the mart: {', '.join(waves)}"
      + ("" if all(done.values()) else " (stream still going)"))
sys.exit(1 if failed else 0)
