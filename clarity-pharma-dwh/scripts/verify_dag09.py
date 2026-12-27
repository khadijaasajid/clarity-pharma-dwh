"""
Phase 3 (CC) - Step 5: verify what dag_09 made (READ ONLY)
==========================================================
Reads the files that Power BI will load and works the main KPIs out again from
file 03 in PostgreSQL and the tables in DuckDB. It changes nothing.

    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag09.py
"""

import glob
import os
import sys

import duckdb
import pandas as pd
from sqlalchemy import create_engine, text

DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
EXPORT_DIR = "/opt/airflow/data/exports/cc"
CONN = os.environ.get("STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
VIEWS = ["vw_cc_shipments", "vw_cc_carrier_month", "vw_cc_exposure", "vw_cc_breaches", "vw_cc_lots_at_risk", "vw_cc_batch_trace"]
FACTS = ["FactHourlyThermalExposure", "FactExcursionEvent", "FactShipmentColdChain"]
DIMS = ["DimDevice", "DimVehicle", "DimStorageZone", "DimWarehouse", "DimCarrier", "DimDeliveryProfile", "DimDate"]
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
have = set(duck.execute("SELECT table_name FROM information_schema.tables").df().table_name)
lost = [t for t in VIEWS + ["cc_query_performance_log"] if t not in have]
if lost:
    print(f"Not in DuckDB yet: {lost}. Run dag_09_cc_kpis first.")
    sys.exit(1)


def one(sql):
    return duck.execute(sql).fetchone()[0]


def near(a, b, tol=0.01):
    return abs(float(a) - float(b)) <= tol


print("\n=== Files in data/exports/cc ===")
csv = {}
for t in VIEWS + FACTS + DIMS:
    path, n = os.path.join(EXPORT_DIR, f"{t}.csv"), one(f"SELECT COUNT(*) FROM {t}")
    if not os.path.exists(path):
        check(f"{t}.csv exists", False)
        continue
    csv[t] = pd.read_csv(path, low_memory=False)
    check(f"{t}.csv", len(csv[t]) == n, f"{n:,} rows" if len(csv[t]) == n else f"file {len(csv[t]):,}, table {n:,}: run dag_09 again")
if len(csv) < len(VIEWS + FACTS + DIMS):
    print(f"\nRESULT: FAIL ({passed} passed, {failed} failed): files are missing, run dag_09_cc_kpis")
    sys.exit(1)
parts = glob.glob(os.path.join(EXPORT_DIR, "parquet", "FactHourlyThermalExposure", "*", "*", "*.parquet"))
rows = sum(duck.execute("SELECT COUNT(*) FROM read_parquet(?)", [p]).fetchone()[0] for p in parts)
check("Parquet: one file per month, every row", rows == len(csv["FactHourlyThermalExposure"])
      and len(parts) == one("SELECT COUNT(DISTINCT strftime(ExposureDate, '%Y-%m')) FROM FactHourlyThermalExposure"), f"{len(parts)} months")

print("\n=== Carrier KPIs against file 03 ===")
s, m = csv["vw_cc_shipments"], csv["vw_cc_carrier_month"]
with create_engine(CONN).connect() as con:
    con.execute(text("SET TRANSACTION READ ONLY"))
    d = pd.read_sql(text('SELECT "ShipmentID", "CarrierID", "OTIFFlag", "OnTimeDeliveryFlag", "InFullDeliveryFlag", '
                         '"ShippedQuantityPacks", "FreightCostUSD", "DistanceMiles" FROM inv_deliveries'), con)
for c in ("OTIFFlag", "OnTimeDeliveryFlag", "InFullDeliveryFlag"):
    d[c] = d[c].astype(str).str.upper().isin(["Y", "1", "TRUE"])
src = d[d.ShipmentID.isin(s.ShipmentID)].groupby(["CarrierID", "ShipmentID"]).agg(
    otif=("OTIFFlag", "all"), ontime=("OnTimeDeliveryFlag", "all"), full=("InFullDeliveryFlag", "all"),
    packs=("ShippedQuantityPacks", "sum"), usd=("FreightCostUSD", "sum"), miles=("DistanceMiles", "first")).groupby("CarrierID").sum()
for name, t, cols in (
        ("vw_cc_shipments", s.groupby("CarrierID").sum(numeric_only=True), ["OTIFFlag", "OnTimeFlag", "InFullFlag"]),
        ("vw_cc_carrier_month", m.groupby("CarrierID").sum(numeric_only=True), ["OTIFShipments", "OnTimeShipments", "InFullShipments"])):
    check(f"{name}: OTIF, on time and in full per carrier", (t[cols].to_numpy() == src[["otif", "ontime", "full"]].astype(int).to_numpy()).all())
    check(f"{name}: packs, miles and freight (USD x 280) per carrier", (t.ShippedQuantityPacks == src.packs).all()
          and (t.DistanceMiles - src.miles.astype(float)).abs().lt(0.5).all() and (t.FreightCostPKR - src.usd.astype(float) * 280).abs().lt(1).all())
base = s[s.SourceBatch == "baseline"]
got = (round(100 * base.OTIFFlag.mean(), 1), round(100 * base.OTIFInSpecFlag.mean(), 1))
check("baseline: OTIF 88.3%, OTIF + in-spec 87.9%", got == (88.3, 87.9), got)

print("\n=== Exposure, breaches, stock at risk and traceability ===")
e, b, lots, t = (csv[v] for v in ("vw_cc_exposure", "vw_cc_breaches", "vw_cc_lots_at_risk", "vw_cc_batch_trace"))
check("exposure minutes = breach minutes (+ breaches still going on)", 0 <= e.MinutesOutOfRange.sum() - b.DurationMinutes.sum() <= 24 * 180 * 3,
      f"{e.MinutesOutOfRange.sum():,} and {b.DurationMinutes.sum():,}")
check("24 zones and at most 20 vehicles", e[e.PlaceType == "Zone"].Place.nunique() == 24 and e[e.PlaceType == "Vehicle"].Place.nunique() <= 20)
check("every breach has a place", b.Place.notna().all() and (b.Place != "UNKNOWN").all())
check("test breaches are marked", b.IsTestBreach.sum() == one("SELECT COUNT(TestBreachID) FROM FactExcursionEvent"), f"{int(b.IsTestBreach.sum())}")
v = lots[lots.SourceBatch == "baseline"].LotValueAtRiskPKR.sum() / 1e6
check("baseline: PKR 636M of stock at risk, each lot once", near(v, 636.4, 0.1) and not lots.duplicated(["SourceBatch", "WarehouseLotID"]).any(), f"{v:.1f}M")
line = d.merge(s[["ShipmentID"]], on="ShipmentID")
check("trace: every line of the delivered shipments", len(t.drop_duplicates(["ShipmentID", "ShipmentLineNumber"])) == len(line), f"{len(line):,} lines")
nolog = t[t.HasZoneLogger == 0]
check("trace: storage minutes are blank without a zone logger", nolog.StorageMinutesOut.isna().all(), f"{len(nolog):,} of {len(t):,} rows")

print("\n=== Query log (for the Query dashboard) ===")
log = duck.execute("""SELECT QueryName, Status, ExecutionTimeMs FROM cc_query_performance_log
                      WHERE RunID = (SELECT RunID FROM cc_query_performance_log ORDER BY LogID DESC LIMIT 1)""").df()
check("last run: 8 queries, all successful", log.QueryName.nunique() == 8 and (log.Status == "SUCCESS").all(), f"{log.ExecutionTimeMs.sum():.0f} ms in total")

print(f"\nRESULT: {'PASS' if failed == 0 else 'FAIL'} ({passed} passed, {failed} failed), waves: {', '.join(sorted(s.SourceBatch.unique()))}")
sys.exit(1 if failed else 0)
