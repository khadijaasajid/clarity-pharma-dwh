"""
DAG 06 - Inventory (INV) re-key + KPI query layer
=================================================
Phase 2, step 4. Runs after dag_05 (and after every dag_02 run).

Part 1 - RE-KEY (option B)
  Phase 1 dag_02 drops and rebuilds DimMedicine and DimDate and numbers the
  keys from 1 again, so a new SCD2 row or a wider calendar can shift every
  MedicineSK / DateSK. Every INV fact stores the natural values (MedicineID and
  the real dates), so this task recomputes each key from them and UPDATEs only
  the rows whose key changed:
    MedicineSK  = Phase 1 lookup_medicine_sk (version valid on the row's date)
    *DateSK     = DimDate.DateSK of the real date, 0 (Unknown) if not in DimDate
  Running it twice updates 0 rows the second time. Counts are logged.
  It is an UPDATE of key columns only: no row is added or removed.

Part 2 - KPI QUERY LAYER (same pattern as dag_03)
  * Views for Power BI (CREATE OR REPLACE VIEW - a view holds no data, so
    replacing its definition loses nothing; tables are never dropped):
      vw_inv_stock_position   warehouse x medicine x day, stock status, days of cover
      vw_inv_expiry_risk      day x warehouse x medicine x 30/60/90 bucket
      vw_inv_warehouse_ops    day x warehouse: FEFO, picking accuracy, bins, cycle counts
      vw_inv_replenishment    shipment line with carrier, plant, OTIF flags
      vw_inv_monthly_kpis     month x warehouse KPI summary
    Every view keeps SourceBatch and the real dates, nothing is hardcoded to a
    year, so Power BI can show baseline only first and add batch_1 / batch_2 later.
  * 10 timed KPI queries, logged to inv_query_performance_log
    (DuckDB, CREATE IF NOT EXISTS + append, separate from dag_03's
    query_performance_log which dag_03 recreates every run) and to Postgres
    public.inv_query_performance_log for Grafana.
  * CSV exports to data/exports/inv/ (views + INV dims + facts + DimDate /
    DimMedicine). Export files are rewritten each run, like dag_03's exports;
    they are copies, the data stays in DuckDB.
  * Step 6: Parquet copies of FactInventorySnapshot and FactStockPosition,
    partitioned by snapshot month (Hive folders), in data/exports/inv/parquet/:
      FactInventorySnapshot/SnapshotYear=2026/SnapshotMonth=7/data_0.parquet
    Written to a temp folder and checked, then copied file by file into place
    (no folder renames, they fail on Windows bind mounts). Like the CSVs it is a
    copy rebuilt from DuckDB each run; DuckDB itself is only read.

Checks (ERROR stops the run, all logged to inv_dwh_check_metrics):
  re-key: 0 key mismatches after the update, Unknown counts, rows unchanged
  views : row counts reconcile with the facts (joins neither drop nor
          duplicate rows), measure totals match, % KPIs within 0..100,
          SourceBatch / dates never NULL
  export: each CSV has as many rows as its source

Step 5 (chain): dag_05 starts this DAG for each wave when the Airflow Variable
run_inv is "true". Before any DuckDB write it waits until SDI (dag_00..dag_03)
is idle. It is the end of the chain.

Trigger: {"batch_folder": "batch_2"} (only used as a label in the logs;
the re-key and views always cover all loaded waves). Run when no other DAG
writes to DuckDB.
"""

import os
import sys
import time
from datetime import datetime, timedelta

import duckdb
import numpy as np
import pandas as pd
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text

DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
DATA_DIR = "/opt/airflow/data"
SCRIPTS_DIR = "/opt/airflow/scripts"
if SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_DIR)
from inv_chain import trigger_next, wait_for_sdi_idle  # noqa: E402  (step 5 chain helpers)
METRICS_DIR = os.path.join(DATA_DIR, "exports")
EXPORT_DIR = os.path.join(DATA_DIR, "exports", "inv")
PARQUET_DIR = os.path.join(EXPORT_DIR, "parquet")
STAGING_CONN = os.environ.get(
    "STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
WAVES = ["baseline", "batch_1", "batch_2"]

try:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from dag_02_transform_sdi import lookup_medicine_sk  # noqa: E402  (same SCD2 rule as Phase 1)
    MED_LOOKUP_SOURCE = "dag_02_transform_sdi.lookup_medicine_sk"
except Exception:                                         # pragma: no cover
    from dag_05_inv_transform import lookup_medicine_sk  # noqa: E402  (its byte-identical copy)
    MED_LOOKUP_SOURCE = "dag_05_inv_transform.lookup_medicine_sk"

# fact -> natural key, date used for the medicine version, date-key columns
REKEY = {
    "FactInventorySnapshot": {"key": ["InventorySnapshotID"], "med_date": "SnapshotDate",
                              "dates": {"SnapshotDateSK": "SnapshotDate", "BatchExpiryDateSK": "BatchExpiryDate"}},
    "FactReplenishment": {"key": ["ShipmentID", "ShipmentLineNumber"], "med_date": "DispatchDate",
                          "dates": {"DispatchDateSK": "DispatchDate", "PromisedDeliveryDateSK": "PromisedDeliveryDate",
                                    "ActualDeliveryDateSK": "ActualDeliveryDate"}},
    "FactStockPosition": {"key": ["SnapshotDate", "WarehouseID", "MedicineID"], "med_date": "SnapshotDate",
                          "dates": {"SnapshotDateSK": "SnapshotDate"}},
}

default_args = {"owner": "clarity_pharma", "depends_on_past": False, "email_on_failure": False,
                "retries": 1, "retry_delay": timedelta(minutes=2)}

dag = DAG(
    dag_id="dag_06_inv_rekey_kpis",
    default_args=default_args,
    description="INV: re-key facts to Phase 1 dims, KPI views, timed queries, CSV exports",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["inv", "rekey", "query_layer", "kpi"],
)


# ══════════════════════════════════════════════
# Helpers (same style as dag_05)
# ══════════════════════════════════════════════
def label(context):
    conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}
    return conf.get("batch_folder", "all")


def duck(read_only=False):
    """DuckDB allows one writer. Step 5: before writing, wait until no SDI DAG
    (dag_00..dag_03) is running or queued, so SDI always has the lock first.
    Then retry a few times if the file is still busy."""
    if not read_only:
        wait_for_sdi_idle()
    last = None
    for attempt in range(6):
        try:
            return duckdb.connect(DUCKDB_PATH, read_only=read_only)
        except duckdb.IOException as e:
            last = e
            print(f"DuckDB busy ({e}); retry {attempt + 1}/6 in 20s")
            time.sleep(20)
    raise AirflowException(f"could not open {DUCKDB_PATH}: {last}")


def pg():
    return create_engine(STAGING_CONN)


def append_csv(name, rows):
    if not rows:
        return
    os.makedirs(METRICS_DIR, exist_ok=True)
    path = os.path.join(METRICS_DIR, f"{name}.csv")
    pd.DataFrame(rows).to_csv(path, mode="a", header=not os.path.exists(path), index=False)


def append_pg(name, rows):
    if rows:
        try:
            pd.DataFrame(rows).to_sql(name, pg(), schema="public", if_exists="append", index=False)
        except Exception as e:
            print(f"could not write {name} to Postgres: {e}")


class Checks:
    def __init__(self, stage, wave, run_id):
        self.stage, self.wave, self.run_id, self.rows = stage, wave, run_id, []

    def add(self, obj, name, failed, total=None, severity="ERROR", detail=""):
        failed = int(failed)
        status = "PASS" if failed == 0 else {"ERROR": "FAIL", "WARN": "WARN"}.get(severity, "INFO")
        self.rows.append({"RunID": self.run_id, "Stage": self.stage, "Wave": self.wave, "Object": obj,
                          "CheckName": name, "Severity": severity, "Status": status, "FailedRows": failed,
                          "TotalRows": None if total is None else int(total), "Detail": str(detail)[:500],
                          "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        tag = {"PASS": "  ok ", "FAIL": "FAIL ", "WARN": "warn ", "INFO": "info "}[status]
        tot = "" if total is None else f" / {int(total):,}"
        print(f"[{tag}] {obj:24s} {name:55s} {failed:>9,}{tot}{' | ' + str(detail) if detail else ''}")

    def finish(self):
        append_csv("inv_dwh_check_metrics", self.rows)
        append_pg("inv_dwh_check_metrics", self.rows)
        fails = [r for r in self.rows if r["Status"] == "FAIL"]
        warns = sum(r["Status"] == "WARN" for r in self.rows)
        print(f"\n--- {self.stage}: {len(self.rows) - len(fails) - warns} passed/info, "
              f"{warns} warnings, {len(fails)} errors ---")
        if fails:
            raise AirflowException(f"{len(fails)} ERROR checks failed in {self.stage}:\n"
                                   + "\n".join(f"  {r['Object']}: {r['CheckName']} ({r['FailedRows']}) {r['Detail']}"
                                               for r in fails))


# ══════════════════════════════════════════════
# Task 1: inputs
# ══════════════════════════════════════════════
def check_inputs(**context):
    checks = Checks("dag06_check_inputs", label(context), context["run_id"])
    con = duck(read_only=True)
    tables = set(con.execute("SELECT table_name FROM information_schema.tables").df().table_name)
    for t in ["DimMedicine", "DimDate", "DimWarehouse", "DimStorageZone", "DimProductionBatch", "DimCarrier",
              "DimInventoryProfile", "DimDeliveryProfile", "DimStockStatus"] + list(REKEY):
        checks.add(t, "table exists", 0 if t in tables else 1)
    if all(t in tables for t in REKEY):
        loaded = set(con.execute("SELECT DISTINCT SourceBatch FROM FactInventorySnapshot").df().SourceBatch)
        staged = set(pd.read_sql('SELECT DISTINCT "SourceBatch" FROM inv_warehouse_snapshot', pg()).SourceBatch)
        missing = sorted(staged - loaded)
        checks.add("FactInventorySnapshot", "every staged wave is transformed", len(missing), None, "WARN",
                   f"run dag_05 for {missing}" if missing else f"waves: {sorted(loaded)}")
        for t in REKEY:
            checks.add(t, "has rows", 1 if con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] == 0 else 0)
    con.close()
    print(f"Medicine version lookup: {MED_LOOKUP_SOURCE}")
    checks.finish()


# ══════════════════════════════════════════════
# Task 2: re-key
# ══════════════════════════════════════════════
def mismatch_counts(con):
    """Rows whose stored keys disagree with their natural values (0 = in sync)."""
    out = {}
    for f, spec in REKEY.items():
        out[(f, "MedicineSK")] = con.execute(f"""
            SELECT COUNT(*) FROM {f} x LEFT JOIN DimMedicine m ON m.MedicineSK = x.MedicineSK
            WHERE m.MedicineSK IS NULL OR m.MedicineID <> x.MedicineID""").fetchone()[0]
        for sk, dcol in spec["dates"].items():
            out[(f, sk)] = con.execute(f"""
                SELECT COUNT(*) FROM {f} x LEFT JOIN DimDate d ON d.DateSK = x.{sk}
                WHERE (x.{sk} <> 0 AND (d.DateSK IS NULL OR d.FullDate <> x.{dcol}))
                   OR (x.{sk} = 0 AND EXISTS (SELECT 1 FROM DimDate z WHERE z.FullDate = x.{dcol} AND z.DateSK <> 0))
            """).fetchone()[0]
    return out


def key_diffs(con, f, spec, meds, dmap):
    """Recompute every key of fact f from its natural values. Returns the rows
    whose stored keys differ (with the correct keys), counts per column, rows."""
    cols = list(dict.fromkeys(spec["key"] + ["MedicineID", spec["med_date"], "MedicineSK"]
                              + list(spec["dates"]) + list(spec["dates"].values())))
    cur = con.execute(f"SELECT {', '.join(cols)} FROM {f}").df()
    new = cur[spec["key"]].copy()
    new["MedicineSK_new"] = np.asarray(lookup_medicine_sk(cur, spec["med_date"], meds)).astype(int)
    changed = cur.MedicineSK.astype(int).to_numpy() != new.MedicineSK_new.to_numpy()
    per_col = {"MedicineSK": int(changed.sum())}
    for sk, dcol in spec["dates"].items():
        new[sk + "_new"] = pd.to_datetime(cur[dcol]).dt.date.map(dmap).fillna(0).astype(int).to_numpy()
        diff = cur[sk].astype(int).to_numpy() != new[sk + "_new"].to_numpy()
        per_col[sk] = int(diff.sum())
        changed |= diff
    return new[changed], per_col, len(cur)


def rekey_facts(**context):
    run_id = context["run_id"]
    checks = Checks("dag06_rekey", label(context), run_id)
    con = duck()
    before = mismatch_counts(con)
    meds = con.execute("SELECT MedicineSK, MedicineID, ValidFrom FROM DimMedicine WHERE MedicineSK <> 0").df()
    dd = con.execute("SELECT DateSK, FullDate FROM DimDate WHERE DateSK <> 0").df()
    dmap = dict(zip(pd.to_datetime(dd.FullDate).dt.date, dd.DateSK.astype(int)))
    metrics = []

    for f, spec in REKEY.items():
        t0 = time.time()
        upd, per_col, n_rows = key_diffs(con, f, spec, meds, dmap)
        if len(upd):
            con.register("_rekey", upd)
            on = " AND ".join(f"f.{k} = r.{k}" for k in spec["key"])
            sets = ", ".join([f"MedicineSK = r.MedicineSK_new"] + [f"{sk} = r.{sk}_new" for sk in spec["dates"]])
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute(f"UPDATE {f} AS f SET {sets} FROM _rekey r WHERE {on}")
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            finally:
                con.unregister("_rekey")
        n_after = con.execute(f"SELECT COUNT(*) FROM {f}").fetchone()[0]
        checks.add(f, "row count unchanged by re-key", abs(n_after - n_rows), n_rows)
        checks.add(f, "rows re-keyed", 0, n_rows, "INFO",
                   f"{len(upd):,} rows updated; by column: {per_col}")
        for c in ["MedicineSK"] + list(spec["dates"]):
            metrics.append({"RunID": run_id, "Wave": label(context), "Object": f, "Column": c,
                            "RowsChecked": n_rows, "RowsUpdated": per_col[c],
                            "MismatchesBefore": int(before[(f, c)]),
                            "LoadTimeSec": round(time.time() - t0, 2),
                            "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        print(f"{f}: {len(upd):,} of {n_rows:,} rows re-keyed {per_col} in {time.time() - t0:.1f}s")

    # recompute from scratch: every stored key must now equal the Phase 1 lookup
    for f, spec in REKEY.items():
        left, per_col, n_rows = key_diffs(con, f, spec, meds, dmap)
        checks.add(f, "all keys = Phase 1 lookup of MedicineID + real dates (recomputed)", len(left), n_rows,
                   "ERROR", str(per_col) if len(left) else "")
    after = mismatch_counts(con)
    for (f, c), n in after.items():
        checks.add(f, f"{c} matches its natural value after re-key", n, None, "ERROR",
                   f"before: {before[(f, c)]:,}")
    for f, spec in REKEY.items():
        checks.add(f, "MedicineSK = 0 (Unknown medicine)",
                   con.execute(f"SELECT COUNT(*) FROM {f} WHERE MedicineSK = 0").fetchone()[0])
        for sk in spec["dates"]:
            n0 = con.execute(f"SELECT COUNT(*) FROM {f} WHERE {sk} = 0").fetchone()[0]
            checks.add(f, f"{sk} = 0 (date outside Phase 1 calendar)", n0, None,
                       "WARN" if "Expiry" in sk else "ERROR", "real date kept in the fact")
    con.close()
    append_csv("inv_rekey_metrics", metrics)
    append_pg("inv_rekey_metrics", metrics)
    checks.finish()


# ══════════════════════════════════════════════
# Task 3: views
# ══════════════════════════════════════════════
VIEWS = {
    "vw_inv_stock_position": """
        SELECT p.SourceBatch, p.SnapshotDate, d.Year, d.Quarter, d.MonthNumber, d.MonthName,
               w.WarehouseID, w.WarehouseName, w.Region, w.WarehouseType, w.State, w.City,
               p.MedicineID, m.MedicineName, m.DiseaseCategory, m.TherapeuticClass,
               s.StockStatus, s.SortOrder AS StockStatusSortOrder, s.IsAlert,
               p.LotCount, p.AvailableQuantityPacks, p.ReservedQuantityPacks, p.ClosingQuantityPacks,
               p.ShippedQuantityPacks, p.AvgDailyDemandPacks, p.DaysOfCover, p.SafetyStockPacks,
               p.ReorderPointPacks, p.OverstockThresholdPacks, p.ShortfallQuantityPacks,
               p.ExcessQuantityPacks, p.InventoryValuePKR, p.ExcessValuePKR, p.StockoutRiskFlag,
               CASE WHEN s.StockStatus = 'Overstock' THEN 1 ELSE 0 END AS OverstockFlag,
               CASE WHEN s.StockStatus = 'Stocked out' THEN 1 ELSE 0 END AS StockedOutFlag,
               p.SnapshotDateSK, p.WarehouseSK, p.MedicineSK, p.StockStatusSK
        FROM FactStockPosition p
        JOIN DimDate d        ON d.DateSK = p.SnapshotDateSK
        JOIN DimWarehouse w   ON w.WarehouseSK = p.WarehouseSK
        JOIN DimMedicine m    ON m.MedicineSK = p.MedicineSK
        JOIN DimStockStatus s ON s.StockStatusSK = p.StockStatusSK""",
    "vw_inv_expiry_risk": """
        SELECT f.SourceBatch, f.SnapshotDate, d.Year, d.MonthNumber,
               w.WarehouseID, w.WarehouseName, w.Region, f.MedicineID, m.MedicineName, m.DiseaseCategory,
               ip.ExpiryRiskBucket, ip.ExpiryBucketSortOrder,
               COUNT(DISTINCT f.WarehouseLotID) AS LotCount,
               SUM(f.ClosingQuantityPacks)      AS ClosingQuantityPacks,
               SUM(f.InventoryValuePKR)         AS InventoryValuePKR,
               SUM(f.AtRiskValuePKR)            AS AtRiskValuePKR,
               SUM(f.ExpiredQuantityPacks)      AS ExpiredQuantityPacks,
               SUM(f.ExpiredValuePKR)           AS ExpiredValuePKR,
               SUM(f.NearExpiryFlag)            AS NearExpiryLotDays,
               SUM(f.BelowMinShelfLifeFlag)     AS BelowMinShelfLifeLotDays,
               SUM(f.ClosingQuantityPacks * f.DaysRemainingShelfLife) AS PackWeightedDaysRemaining,
               SUM(f.ClosingQuantityPacks * f.RemainingShelfLifePct)  AS PackWeightedShelfLifePct,
               COUNT(*) AS LotDays
        FROM FactInventorySnapshot f
        JOIN DimDate d              ON d.DateSK = f.SnapshotDateSK
        JOIN DimWarehouse w         ON w.WarehouseSK = f.WarehouseSK
        JOIN DimMedicine m          ON m.MedicineSK = f.MedicineSK
        JOIN DimInventoryProfile ip ON ip.InventoryProfileSK = f.InventoryProfileSK
        GROUP BY ALL""",
    "vw_inv_warehouse_ops": """
        SELECT f.SourceBatch, f.SnapshotDate, d.Year, d.MonthNumber, d.IsWeekend,
               w.WarehouseID, w.WarehouseName, w.Region, w.WarehouseTotalCapacityPacks,
               COUNT(*)                                AS LotDays,
               SUM(f.FEFOComplianceFlag)               AS FEFOCompliantLotDays,
               SUM(CASE WHEN f.PickedQuantityPacks > 0 THEN 1 ELSE 0 END) AS PickingLotDays,
               SUM(CASE WHEN f.PickedQuantityPacks > 0 THEN f.FEFOComplianceFlag ELSE 0 END) AS FEFOCompliantPickingLotDays,
               SUM(f.StockoutFlag)                     AS StockedOutLotDays,
               AVG(f.OrderPickingAccuracyPct)          AS AvgOrderPickingAccuracyPct,
               AVG(f.DockToStockHours)                 AS AvgDockToStockHours,
               SUM(f.PickedQuantityPacks)              AS PickedQuantityPacks,
               SUM(f.ShippedQuantityPacks)             AS ShippedQuantityPacks,
               SUM(f.ReceivedQuantityPacks)            AS ReceivedQuantityPacks,
               SUM(f.DamagedQuantityPacks)             AS DamagedQuantityPacks,
               SUM(ABS(f.CycleCountVariancePacks))     AS AbsCycleCountVariancePacks,
               SUM(f.ClosingQuantityPacks)             AS ClosingQuantityPacks,
               SUM(f.AllocatedBinCapacityPacks)        AS AllocatedBinCapacityPacks,
               SUM(f.InventoryValuePKR)                AS InventoryValuePKR,
               SUM(f.ShippedQuantityPacks * f.UnitCostPKR) AS ShippedValuePKR
        FROM FactInventorySnapshot f
        JOIN DimDate d      ON d.DateSK = f.SnapshotDateSK
        JOIN DimWarehouse w ON w.WarehouseSK = f.WarehouseSK
        GROUP BY ALL""",
    "vw_inv_replenishment": """
        SELECT r.SourceBatch, r.DispatchDate, r.PromisedDeliveryDate, r.ActualDeliveryDate,
               d.Year AS DispatchYear, d.MonthNumber AS DispatchMonth,
               r.ShipmentID, r.ShipmentLineNumber, w.WarehouseID, w.WarehouseName, w.Region,
               r.MedicineID, m.MedicineName, m.DiseaseCategory,
               b.ProductionBatchID, b.PlantID, b.PlantName, c.CarrierID, c.CarrierName, c.TransportMode,
               p.OnTimeDeliveryFlag, p.InFullDeliveryFlag, p.OTIFFlag, p.ColdChainRequiredFlag,
               p.TemperatureExcursionFlag, p.DeliveryExceptionReason,
               r.ShippedQuantityPacks, r.ReceivedQuantityPacks, r.DamagedQuantityPacks, r.ShortQuantityPacks,
               r.DistanceMiles, r.TransitHours, r.FreightCostPKR, r.FreightCostPerPackPKR,
               r.DeliveryDelayDays, r.ReleaseToDeliveryDays, r.ShelfLifeAtReceiptDays, r.ShelfLifeAtReceiptPct,
               CASE WHEN p.OTIFFlag = 'Y' THEN 1 ELSE 0 END AS OTIFLine,
               CASE WHEN p.OTIFFlag = 'Y' AND r.DamagedQuantityPacks = 0 AND p.TemperatureExcursionFlag = 'N'
                    THEN 1 ELSE 0 END AS PerfectOrderLine,
               CASE WHEN p.TemperatureExcursionFlag = 'Y' THEN 1 ELSE 0 END AS TemperatureExcursionLine
        FROM FactReplenishment r
        JOIN DimDate d             ON d.DateSK = r.DispatchDateSK
        JOIN DimWarehouse w        ON w.WarehouseSK = r.WarehouseSK
        JOIN DimMedicine m         ON m.MedicineSK = r.MedicineSK
        JOIN DimProductionBatch b  ON b.BatchSK = r.BatchSK
        JOIN DimCarrier c          ON c.CarrierSK = r.CarrierSK
        JOIN DimDeliveryProfile p  ON p.DeliveryProfileSK = r.DeliveryProfileSK""",
    "vw_inv_monthly_kpis": """
        WITH month_end AS (      -- last snapshot day of each month per wave and warehouse
            SELECT SourceBatch, WarehouseID, DATE_TRUNC('month', SnapshotDate) AS MonthStart,
                   MAX(SnapshotDate) AS MonthEndDate
            FROM FactStockPosition GROUP BY 1, 2, 3
        ), pos AS (
            SELECT p.SourceBatch, p.WarehouseID, e.MonthStart,
                   COUNT(*) AS Positions, SUM(p.StockoutRiskFlag) AS StockoutRiskPositions,
                   SUM(CASE WHEN p.StockStatusSK = 5 THEN 1 ELSE 0 END) AS OverstockPositions,
                   SUM(p.AvailableQuantityPacks) AS AvailableQuantityPacks,
                   SUM(p.AvgDailyDemandPacks) AS AvgDailyDemandPacks,
                   SUM(p.ExcessValuePKR) AS ExcessValuePKR, SUM(p.InventoryValuePKR) AS InventoryValuePKR
            FROM FactStockPosition p JOIN month_end e
              ON e.SourceBatch = p.SourceBatch AND e.WarehouseID = p.WarehouseID AND p.SnapshotDate = e.MonthEndDate
            GROUP BY 1, 2, 3
        ), lots AS (
            SELECT SourceBatch, WarehouseID, DATE_TRUNC('month', SnapshotDate) AS MonthStart,
                   COUNT(*) AS LotDays, SUM(FEFOComplianceFlag) AS FEFOCompliantLotDays,
                   SUM(ExpiredValuePKR) AS ExpiredWriteOffPKR,
                   SUM(ShippedQuantityPacks * UnitCostPKR) AS ShippedValuePKR,
                   AVG(OrderPickingAccuracyPct) AS AvgOrderPickingAccuracyPct
            FROM FactInventorySnapshot GROUP BY 1, 2, 3
        ), risk AS (
            SELECT f.SourceBatch, f.WarehouseID, e.MonthStart, SUM(f.AtRiskValuePKR) AS AtRiskValuePKR
            FROM FactInventorySnapshot f JOIN month_end e
              ON e.SourceBatch = f.SourceBatch AND e.WarehouseID = f.WarehouseID AND f.SnapshotDate = e.MonthEndDate
            GROUP BY 1, 2, 3
        ), repl AS (
            SELECT r.SourceBatch, w.WarehouseID, DATE_TRUNC('month', r.ActualDeliveryDate) AS MonthStart,
                   COUNT(*) AS DeliveredLines, SUM(CASE WHEN p.OTIFFlag = 'Y' THEN 1 ELSE 0 END) AS OTIFLines,
                   SUM(r.FreightCostPKR) AS FreightCostPKR, SUM(r.ShippedQuantityPacks) AS ReplenishedPacks
            FROM FactReplenishment r JOIN DimWarehouse w USING (WarehouseSK)
            JOIN DimDeliveryProfile p USING (DeliveryProfileSK)
            GROUP BY 1, 2, 3
        )
        SELECT l.SourceBatch, l.MonthStart, YEAR(l.MonthStart) AS Year, MONTH(l.MonthStart) AS MonthNumber,
               l.WarehouseID, w.WarehouseName, w.Region, e.MonthEndDate,
               pos.Positions, pos.StockoutRiskPositions, pos.OverstockPositions,
               ROUND(100.0 * pos.StockoutRiskPositions / NULLIF(pos.Positions, 0), 2) AS StockoutRiskPct,
               ROUND(100.0 * pos.OverstockPositions / NULLIF(pos.Positions, 0), 2) AS OverstockPct,
               ROUND(pos.AvailableQuantityPacks / NULLIF(pos.AvgDailyDemandPacks, 0), 1) AS DaysOfCover,
               pos.InventoryValuePKR AS MonthEndInventoryValuePKR, pos.ExcessValuePKR AS MonthEndExcessValuePKR,
               risk.AtRiskValuePKR AS MonthEndAtRiskValuePKR, l.ExpiredWriteOffPKR,
               l.LotDays, l.FEFOCompliantLotDays,
               ROUND(100.0 * l.FEFOCompliantLotDays / NULLIF(l.LotDays, 0), 2) AS FEFOCompliancePct,
               ROUND(l.AvgOrderPickingAccuracyPct, 2) AS AvgOrderPickingAccuracyPct, l.ShippedValuePKR,
               COALESCE(repl.DeliveredLines, 0) AS DeliveredLines, COALESCE(repl.OTIFLines, 0) AS OTIFLines,
               ROUND(100.0 * repl.OTIFLines / NULLIF(repl.DeliveredLines, 0), 2) AS OTIFPct,
               repl.FreightCostPKR, ROUND(repl.FreightCostPKR / NULLIF(repl.ReplenishedPacks, 0), 4) AS FreightCostPerPackPKR
        FROM lots l
        JOIN DimWarehouse w ON w.WarehouseID = l.WarehouseID AND w.WarehouseSK <> 0
        LEFT JOIN month_end e ON e.SourceBatch = l.SourceBatch AND e.WarehouseID = l.WarehouseID AND e.MonthStart = l.MonthStart
        LEFT JOIN pos  ON pos.SourceBatch = l.SourceBatch AND pos.WarehouseID = l.WarehouseID AND pos.MonthStart = l.MonthStart
        LEFT JOIN risk ON risk.SourceBatch = l.SourceBatch AND risk.WarehouseID = l.WarehouseID AND risk.MonthStart = l.MonthStart
        LEFT JOIN repl ON repl.SourceBatch = l.SourceBatch AND repl.WarehouseID = l.WarehouseID AND repl.MonthStart = l.MonthStart""",
}


def build_views(**context):
    checks = Checks("dag06_views", label(context), context["run_id"])
    con = duck()
    ensure_perf_log(con)
    for name, sql in VIEWS.items():
        t0 = time.time()
        con.execute(f"CREATE OR REPLACE VIEW {name} AS {sql}")   # a view holds no data
        log_query(con, context, f"create_{name}", (time.time() - t0) * 1000, "SUCCESS", 0)

    def one(sql):
        v = con.execute(sql).fetchone()[0]
        return 0 if v is None else v

    # joins must neither drop nor duplicate rows
    for view, fact, cmp in (("vw_inv_stock_position", "FactStockPosition", "COUNT(*)"),
                            ("vw_inv_replenishment", "FactReplenishment", "COUNT(*)")):
        nv, nf = one(f"SELECT {cmp} FROM {view}"), one(f"SELECT {cmp} FROM {fact}")
        checks.add(view, f"rows = {fact} rows", abs(nv - nf), nf, "ERROR", f"{nv:,} vs {nf:,}")
    for view, cols in (("vw_inv_expiry_risk", ["ClosingQuantityPacks", "InventoryValuePKR", "AtRiskValuePKR",
                                                "ExpiredValuePKR", "LotDays"]),
                       ("vw_inv_warehouse_ops", ["ClosingQuantityPacks", "ShippedQuantityPacks", "LotDays",
                                                  "FEFOCompliantLotDays", "InventoryValuePKR"])):
        for c in cols:
            src = {"LotDays": "COUNT(*)", "FEFOCompliantLotDays": "SUM(FEFOComplianceFlag)"}.get(c, f"SUM({c})")
            v, f = float(one(f"SELECT SUM({c}) FROM {view}")), float(one(f"SELECT {src} FROM FactInventorySnapshot"))
            checks.add(view, f"total {c} = FactInventorySnapshot", int(abs(v - f) > 0.5), None, "ERROR",
                       f"{v:,.2f} vs {f:,.2f}")
    v = float(one("SELECT SUM(ExpiredWriteOffPKR) FROM vw_inv_monthly_kpis"))
    f = float(one("SELECT SUM(ExpiredValuePKR) FROM FactInventorySnapshot"))
    checks.add("vw_inv_monthly_kpis", "total expired write-off = fact", int(abs(v - f) > 0.5), None, "ERROR",
               f"{v:,.2f} vs {f:,.2f}")
    v, f = one("SELECT SUM(LotDays) FROM vw_inv_monthly_kpis"), one("SELECT COUNT(*) FROM FactInventorySnapshot")
    checks.add("vw_inv_monthly_kpis", "total lot-days = fact rows", abs(v - f), f)
    v, f = one("SELECT SUM(DeliveredLines) FROM vw_inv_monthly_kpis"), one("SELECT COUNT(*) FROM FactReplenishment")
    checks.add("vw_inv_monthly_kpis", "delivered lines (months with stock data) <= fact lines", max(0, v - f), f,
               "ERROR", f"{v:,} of {f:,} lines fall in a month that has warehouse snapshots")
    for view, cols in (("vw_inv_monthly_kpis", ["StockoutRiskPct", "OverstockPct", "FEFOCompliancePct", "OTIFPct"]),):
        for c in cols:
            checks.add(view, f"{c} within 0..100", one(f"SELECT COUNT(*) FROM {view} WHERE {c} < 0 OR {c} > 100"))
    for view in VIEWS:
        date_col = {"vw_inv_replenishment": "DispatchDate", "vw_inv_monthly_kpis": "MonthStart"}.get(view, "SnapshotDate")
        checks.add(view, "SourceBatch and date never NULL",
                   one(f"SELECT COUNT(*) FROM {view} WHERE SourceBatch IS NULL OR {date_col} IS NULL"))
        checks.add(view, "row count", 0, one(f"SELECT COUNT(*) FROM {view}"), "INFO")
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 4: timed KPI queries (performance log)
# ══════════════════════════════════════════════
def ensure_perf_log(con):
    con.execute("""CREATE TABLE IF NOT EXISTS inv_query_performance_log (
        LogID INTEGER, RunID VARCHAR, Wave VARCHAR, QueryName VARCHAR, ExecutionTimeMs DOUBLE,
        ExecutedAt TIMESTAMP, Status VARCHAR, RowsReturned INTEGER, ErrorMessage VARCHAR)""")


def log_query(con, context, name, ms, status, rows, err=""):
    log_id = con.execute("SELECT COALESCE(MAX(LogID), 0) + 1 FROM inv_query_performance_log").fetchone()[0]
    row = {"LogID": int(log_id), "RunID": context["run_id"], "Wave": label(context), "QueryName": name,
           "ExecutionTimeMs": round(ms, 2), "ExecutedAt": datetime.now(), "Status": status,
           "RowsReturned": int(rows), "ErrorMessage": err[:300]}
    con.execute("INSERT INTO inv_query_performance_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", list(row.values()))
    append_pg("inv_query_performance_log", [row])


# "As of" = latest snapshot of each wave scope, so nothing is tied to one year
KPI_QUERIES = {
    "IQ1_stockout_risk_by_region_latest": """
        WITH scope AS (SELECT SourceBatch, MAX(SnapshotDate) AS d FROM FactStockPosition GROUP BY 1)
        SELECT v.SourceBatch, v.SnapshotDate, v.Region, COUNT(*) AS Positions,
               ROUND(100.0 * SUM(v.StockoutRiskFlag) / COUNT(*), 1) AS StockoutRiskPct,
               ROUND(100.0 * SUM(v.OverstockFlag) / COUNT(*), 1) AS OverstockPct
        FROM vw_inv_stock_position v JOIN scope s ON s.SourceBatch = v.SourceBatch AND s.d = v.SnapshotDate
        GROUP BY 1, 2, 3 ORDER BY 1, StockoutRiskPct DESC""",
    "IQ2_days_of_cover_by_warehouse_latest": """
        WITH scope AS (SELECT SourceBatch, MAX(SnapshotDate) AS d FROM FactStockPosition GROUP BY 1)
        SELECT v.SourceBatch, v.WarehouseName,
               ROUND(SUM(v.AvailableQuantityPacks) / NULLIF(SUM(v.AvgDailyDemandPacks), 0), 1) AS DaysOfCover,
               SUM(v.ShortfallQuantityPacks) AS ShortfallPacks, ROUND(SUM(v.ExcessValuePKR) / 1e6, 2) AS ExcessValueMPKR
        FROM vw_inv_stock_position v JOIN scope s ON s.SourceBatch = v.SourceBatch AND s.d = v.SnapshotDate
        GROUP BY 1, 2 ORDER BY 1, 3""",
    "IQ3_expiry_matrix_30_60_90_latest": """
        WITH scope AS (SELECT SourceBatch, MAX(SnapshotDate) AS d FROM FactInventorySnapshot GROUP BY 1)
        SELECT e.SourceBatch, e.ExpiryRiskBucket, e.ExpiryBucketSortOrder, SUM(e.ClosingQuantityPacks) AS Packs,
               ROUND(SUM(e.InventoryValuePKR) / 1e6, 2) AS ValueMPKR
        FROM vw_inv_expiry_risk e JOIN scope s ON s.SourceBatch = e.SourceBatch AND s.d = e.SnapshotDate
        GROUP BY 1, 2, 3 ORDER BY 1, 3""",
    "IQ4_fefo_compliance_by_warehouse_month": """
        SELECT SourceBatch, Year, MonthNumber, WarehouseName,
               ROUND(100.0 * SUM(FEFOCompliantLotDays) / SUM(LotDays), 2) AS FEFOPct,
               ROUND(100.0 * SUM(FEFOCompliantPickingLotDays) / NULLIF(SUM(PickingLotDays), 0), 2) AS FEFOPickingPct
        FROM vw_inv_warehouse_ops GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4""",
    "IQ5_otif_perfect_order_by_carrier": """
        SELECT SourceBatch, CarrierName, TransportMode, COUNT(*) AS Lines,
               ROUND(100.0 * AVG(OTIFLine), 1) AS OTIFPct, ROUND(100.0 * AVG(PerfectOrderLine), 1) AS PerfectOrderPct,
               ROUND(AVG(DeliveryDelayDays), 2) AS AvgDelayDays,
               ROUND(SUM(FreightCostPKR) / SUM(ShippedQuantityPacks), 2) AS FreightPerPackPKR
        FROM vw_inv_replenishment GROUP BY 1, 2, 3 ORDER BY 1, OTIFPct""",
    "IQ6_expired_writeoff_by_medicine": """
        SELECT SourceBatch, DiseaseCategory, MedicineName, SUM(ExpiredQuantityPacks) AS ExpiredPacks,
               ROUND(SUM(ExpiredValuePKR), 2) AS ExpiredValuePKR
        FROM vw_inv_expiry_risk GROUP BY 1, 2, 3 HAVING SUM(ExpiredQuantityPacks) > 0
        ORDER BY 1, ExpiredValuePKR DESC""",
    "IQ7_inventory_turnover_by_warehouse_year": """
        SELECT SourceBatch, Year, WarehouseName, ROUND(SUM(ShippedValuePKR) / 1e6, 2) AS ShippedValueMPKR,
               ROUND(AVG(InventoryValuePKR) / 1e6, 2) AS AvgDailyStockValueMPKR,
               ROUND(SUM(ShippedValuePKR) / NULLIF(AVG(InventoryValuePKR), 0), 3) AS TurnoverInPeriod,
               COUNT(DISTINCT SnapshotDate) AS SnapshotDays
        FROM vw_inv_warehouse_ops GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""",
    "IQ8_transfer_candidates_latest": """
        WITH scope AS (SELECT SourceBatch, MAX(SnapshotDate) AS d FROM FactStockPosition GROUP BY 1),
        latest AS (SELECT v.* FROM vw_inv_stock_position v JOIN scope s
                   ON s.SourceBatch = v.SourceBatch AND s.d = v.SnapshotDate)
        SELECT short.SourceBatch, short.MedicineName, short.WarehouseName AS ShortWarehouse,
               short.ShortfallQuantityPacks, over.WarehouseName AS ExcessWarehouse, over.ExcessQuantityPacks
        FROM latest short JOIN latest over
          ON over.SourceBatch = short.SourceBatch AND over.MedicineID = short.MedicineID
         AND over.WarehouseID <> short.WarehouseID
        WHERE short.StockoutRiskFlag = 1 AND over.ExcessQuantityPacks > 0
        ORDER BY 1, short.ShortfallQuantityPacks DESC LIMIT 50""",
    "IQ9_shelf_life_at_receipt_by_plant": """
        SELECT SourceBatch, PlantName, COUNT(*) AS Lines, ROUND(AVG(ShelfLifeAtReceiptPct), 1) AS AvgShelfLifeAtReceiptPct,
               ROUND(AVG(ReleaseToDeliveryDays), 1) AS AvgReleaseToDeliveryDays
        FROM vw_inv_replenishment GROUP BY 1, 2 ORDER BY 1, 2""",
    "IQ10_monthly_kpi_trend": """
        SELECT SourceBatch, MonthStart, ROUND(AVG(StockoutRiskPct), 2) AS StockoutRiskPct,
               ROUND(AVG(FEFOCompliancePct), 2) AS FEFOPct, ROUND(SUM(MonthEndAtRiskValuePKR) / 1e6, 2) AS AtRiskMPKR,
               ROUND(SUM(ExpiredWriteOffPKR) / 1e6, 3) AS WriteOffMPKR
        FROM vw_inv_monthly_kpis GROUP BY 1, 2 ORDER BY 2""",
}


def run_kpi_queries(**context):
    checks = Checks("dag06_kpi_queries", label(context), context["run_id"])
    con = duck()
    ensure_perf_log(con)
    total = 0.0
    for name, sql in KPI_QUERIES.items():
        t0 = time.time()
        try:
            df = con.execute(sql).df()
            ms = (time.time() - t0) * 1000
            total += ms
            log_query(con, context, name, ms, "SUCCESS", len(df))
            checks.add(name, "query ran and returned rows", 1 if len(df) == 0 else 0, None,
                       "WARN" if name == "IQ6_expired_writeoff_by_medicine" else "ERROR", f"{len(df)} rows, {ms:.1f} ms")
            print(f"\n{name}: {ms:.1f} ms, {len(df)} rows\n{df.head(8).to_string(index=False)}")
        except Exception as e:
            ms = (time.time() - t0) * 1000
            log_query(con, context, name, ms, "FAILED", 0, str(e))
            checks.add(name, "query ran", 1, None, "ERROR", str(e)[:200])
    print(f"\nTotal KPI query time {total:.1f} ms over {len(KPI_QUERIES)} queries")
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 5: CSV exports for Power BI
# ══════════════════════════════════════════════
EXPORTS = list(VIEWS) + ["DimWarehouse", "DimStorageZone", "DimProductionBatch", "DimCarrier", "DimInventoryProfile",
                         "DimDeliveryProfile", "DimStockStatus", "FactReplenishment", "FactInventorySnapshot",
                         "FactStockPosition", "DimMedicine", "DimDate", "inv_query_performance_log"]


def export_csvs(**context):
    checks = Checks("dag06_exports", label(context), context["run_id"])
    os.makedirs(EXPORT_DIR, exist_ok=True)
    con = duck(read_only=True)
    for t in EXPORTS:
        path = os.path.join(EXPORT_DIR, f"{t}.csv")
        n = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        order = {"FactInventorySnapshot": " ORDER BY SnapshotDate, InventorySnapshotID",
                 "FactStockPosition": " ORDER BY SnapshotDate, WarehouseID, MedicineID",
                 "FactReplenishment": " ORDER BY DispatchDate, ShipmentID"}.get(t, "")
        t0 = time.time()
        # rewrites the export file (a copy); the data itself stays in DuckDB
        con.execute(f"COPY (SELECT * FROM {t}{order}) TO '{path}' (HEADER, DELIMITER ',')")
        with open(path, "rb") as fh:
            n_file = sum(1 for _ in fh) - 1
        checks.add(t, "CSV rows = source rows", abs(n_file - n), n, "ERROR",
                   f"{os.path.basename(path)}, {os.path.getsize(path) / 1048576:.1f} MB, {time.time() - t0:.1f}s")
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 6 (step 6): snapshot facts partitioned by snapshot month (Parquet)
# ══════════════════════════════════════════════
PARTITIONED = {"FactInventorySnapshot": "InventorySnapshotID", "FactStockPosition": "WarehouseID, MedicineID"}


def _rm_quiet(path):
    """Best-effort delete of one of this task's own export files / folders (never raises)."""
    import shutil
    try:
        if os.path.isdir(path):
            shutil.rmtree(path)
        elif os.path.exists(path):
            os.remove(path)
        return True
    except OSError as e:
        print(f"WARNING: could not delete {path} ({e}); it is only an export copy, delete it by hand if you like.")
        return False


def _sync_folder(src, dst):
    """Make dst hold exactly src's .parquet files, file by file: copy every new file
    over (overwrite in place), then remove .parquet files dst has that src doesn't,
    then empty month folders. No folder is ever renamed: renaming folders fails on
    Windows Docker Desktop bind mounts (PermissionError). Returns (copied, removed)."""
    import shutil
    new = set()
    for root, _, files in os.walk(src):
        for f in files:
            if f.endswith(".parquet"):
                rel = os.path.relpath(os.path.join(root, f), src)
                new.add(rel)
                os.makedirs(os.path.join(dst, os.path.dirname(rel)), exist_ok=True)
                shutil.copyfile(os.path.join(src, rel), os.path.join(dst, rel))
    removed = 0
    for root, _, files in os.walk(dst):
        for f in files:
            rel = os.path.relpath(os.path.join(root, f), dst)
            if f.endswith(".parquet") and rel not in new:
                removed += _rm_quiet(os.path.join(dst, rel))
    for root, dirs, files in sorted(os.walk(dst), key=lambda x: -len(x[0])):   # deepest first
        if root != dst and not os.listdir(root):
            _rm_quiet(root)
    return len(new), removed


def export_parquet(**context):
    """Copies of the two daily snapshot facts as Hive-partitioned Parquet
    (SnapshotYear=YYYY/SnapshotMonth=M). Month, not day: one folder per day would
    mean 1,400+ tiny files. Each fact is written to a temp folder and checked; only
    if every check passes are the files copied into the real folder. DuckDB is only
    read, and only files inside data/exports/inv/parquet are ever written or removed."""
    checks = Checks("dag06_parquet", label(context), context["run_id"])
    os.makedirs(PARQUET_DIR, exist_ok=True)
    # leftovers of earlier attempts (temp / previous-copy folders) inside this export folder only
    for d in os.listdir(PARQUET_DIR):
        if d.startswith("_tmp_") or d.endswith("_previous"):
            print(f"removing leftover export folder {d}")
            _rm_quiet(os.path.join(PARQUET_DIR, d))
    tag = str(context["run_id"]).replace(":", "_").replace("+", "_")
    con = duck(read_only=True)
    built = {}
    for t, order in PARTITIONED.items():
        tmp = os.path.join(PARQUET_DIR, f"_tmp_{t}_{tag}")
        t0 = time.time()
        con.execute(f"""COPY (SELECT *, year(SnapshotDate) AS SnapshotYear, month(SnapshotDate) AS SnapshotMonth
                             FROM {t} ORDER BY SnapshotDate, {order})
                        TO '{tmp}' (FORMAT PARQUET, PARTITION_BY (SnapshotYear, SnapshotMonth))""")
        secs = time.time() - t0
        src = con.execute(f"""SELECT COUNT(*), COUNT(DISTINCT (year(SnapshotDate), month(SnapshotDate))),
                                     MIN(SnapshotDate), MAX(SnapshotDate) FROM {t}""").fetchone()
        glob = os.path.join(tmp, "**", "*.parquet")
        got = con.execute(f"""SELECT COUNT(*), COUNT(DISTINCT (SnapshotYear, SnapshotMonth)),
                                     MIN(SnapshotDate), MAX(SnapshotDate),
                                     SUM(CASE WHEN year(SnapshotDate) <> SnapshotYear
                                               OR month(SnapshotDate) <> SnapshotMonth THEN 1 ELSE 0 END)
                              FROM read_parquet('{glob}', hive_partitioning = true)""").fetchone()
        n_files = sum(len([f for f in fs if f.endswith(".parquet")]) for _, _, fs in os.walk(tmp))
        mb = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(tmp) for f in fs) / 1048576
        n_fail = sum(r["Status"] == "FAIL" for r in checks.rows)
        checks.add(t, "Parquet rows = source rows", abs(got[0] - src[0]), src[0], "ERROR",
                   f"{n_files} files, {mb:.1f} MB, {secs:.1f}s")
        checks.add(t, "one partition per snapshot month", abs(got[1] - src[1]), src[1], "ERROR",
                   f"{got[1]} month folders")
        checks.add(t, "every row sits in its own month folder", got[4] or 0, got[0])
        checks.add(t, "same first / last SnapshotDate as source", int((got[2], got[3]) != (src[2], src[3])), None,
                   "ERROR", f"{got[2]} .. {got[3]}")
        if sum(r["Status"] == "FAIL" for r in checks.rows) > n_fail:
            print(f"{t}: checks failed, the previous export is kept")
            _rm_quiet(tmp)
        else:
            built[t] = (tmp, got[0], got[1])
    con.close()                                       # no open handles before touching the files

    for t, (tmp, rows, months) in built.items():
        final = os.path.join(PARQUET_DIR, t)
        copied, removed = _sync_folder(tmp, final)
        # the real folder now holds exactly the checked files
        n_final = sum(len([f for f in fs if f.endswith(".parquet")]) for _, _, fs in os.walk(final))
        checks.add(t, "export folder = checked files", abs(n_final - copied), copied, "ERROR",
                   f"{copied} files copied, {removed} old files removed")
        _rm_quiet(tmp)
        print(f"{t}: {rows:,} rows in {months} month folders -> {final}")
    checks.finish()


# ══════════════════════════════════════════════
t_check = PythonOperator(task_id="check_inputs", python_callable=check_inputs, dag=dag)
t_rekey = PythonOperator(task_id="rekey_facts", python_callable=rekey_facts, dag=dag)
t_views = PythonOperator(task_id="build_views", python_callable=build_views, dag=dag)
t_kpis = PythonOperator(task_id="run_kpi_queries", python_callable=run_kpi_queries, dag=dag)
t_export = PythonOperator(task_id="export_csvs", python_callable=export_csvs, dag=dag)
t_parquet = PythonOperator(task_id="export_parquet", python_callable=export_parquet, dag=dag)

# check_inputs → rekey_facts → build_views → run_kpi_queries → export_csvs → export_parquet
# (one DuckDB writer at a time; the two exports only read)
t_check >> t_rekey >> t_views >> t_kpis >> t_export >> t_parquet
