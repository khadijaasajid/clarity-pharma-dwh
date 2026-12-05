"""
DAG 05 - Inventory (INV) Transform to DuckDB star schema
=======================================================
Phase 2, step 3. Reads the INV staging tables loaded by dag_04 and builds the
inventory mart in the SAME DuckDB file as Phase 1, next to the SDI tables.

New dimensions (Unknown row SK 0 in every one):
  DimWarehouse, DimStorageZone (snowflaked off DimWarehouse), DimProductionBatch,
  DimCarrier, DimInventoryProfile (junk), DimDeliveryProfile (junk),
  DimStockStatus (5 seeded bands)
Conformed, read only (built by Phase 1 dag_02):  DimMedicine (SCD2), DimDate
New facts:
  FactInventorySnapshot  lot x day           (periodic snapshot)
  FactStockPosition      warehouse x medicine x day (aggregated snapshot)
  FactReplenishment      shipment line       (transactional)

Option B (agreed): Phase 1 is never changed. dag_02 rebuilds DimMedicine and
DimDate with new key numbers on every run, so every INV fact also stores the
natural values next to the keys: MedicineID and the real dates (SnapshotDate,
BatchExpiryDate, DispatchDate, ...). dag_05 looks the keys up once at load;
dag_06 (step 4) re-matches them after each dag_02 run. Dates that DimDate
does not cover get DateSK 0 (Unknown) and are counted.

Medicine version: the same lookup_medicine_sk() as Phase 1 dag_02 (imported
from it; a byte-identical copy is used only if that import fails), so both
marts always pick the same SCD2 version for a given date.

Generator quirks handled here (all counted and logged, no row is dropped):
  * NearExpiryFlag recomputed with ONE threshold: days left <= 180
  * DaysRemainingShelfLife = BatchExpiryDate - SnapshotDate, floored at 0
  * RemainingShelfLifePct, ShelfLifeAtReceiptPct clamped to 0..100
  * ReleaseToDeliveryDays, ShelfLifeAtReceiptDays floored at 0
  * AtRiskValuePKR = value of stock with 1..90 days left (expired stock excluded)
  * one row per lot per day is required: check_inputs stops the run if staging
    has the same lot twice on one day (fixed at source by build_inv_sources /
    repair_dup_lot_days.py), and dq_checks re-checks the fact
  * flags Y/N or 1/0 -> 1/0 (facts) or Y/N (junk dims)

Safety (project rule: never wipe data):
  * CREATE TABLE IF NOT EXISTS only. No DROP, no TRUNCATE, no DELETE, no replace.
  * Inserts only, and only rows whose natural key is not in the table yet,
    so re-running a wave inserts 0 rows. Each fact load is one transaction.
  * No FOREIGN KEY constraints to Phase 1 tables (dag_02 drops and recreates
    them, a constraint would make dag_02 fail). Integrity is checked instead.

Data quality checks (ERROR stops the run, WARN is logged), written to
Postgres + CSV table inv_dwh_check_metrics. Row counts per task go to
inv_transform_metrics. See check_* functions.

Trigger: {"batch_folder": "baseline" | "batch_1" | "batch_2"}, in that order,
after dag_04 has loaded the wave and dag_02 has built Phase 1.

Step 5 (chain, Airflow Variable run_inv = "true"): dag_04 starts this DAG with
{"batch_folder": <wave>, "chain": true}; the last task trigger_dag_06 then
starts dag_06. Before any DuckDB write it waits until SDI (dag_00..dag_03) is idle.
A manual trigger (no "chain") runs this DAG only, as before.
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
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text

# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────
DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
DATA_DIR = "/opt/airflow/data"
SCRIPTS_DIR = "/opt/airflow/scripts"
if SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_DIR)
from inv_chain import trigger_next, wait_for_sdi_idle  # noqa: E402  (step 5 chain helpers)
METRICS_DIR = os.path.join(DATA_DIR, "exports")
STAGING_CONN = os.environ.get(
    "STAGING_DB_CONN",
    "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging",
)
WAVES = ["baseline", "batch_1", "batch_2"]
USD_TO_PKR = 280
NEAR_EXPIRY_DAYS = 180       # one threshold for NearExpiryFlag and "Near expiry"
AT_RISK_DAYS = 90            # AtRiskValuePKR: 1..90 days left
OVERSTOCK_DAYS = 90          # days of cover above this = Overstock
DEMAND_WINDOW_DAYS = 30      # avg daily demand = shipped in last 30 calendar days / 30

STOCK_STATUS_SEED = [
    (1, "Stocked out", "Available stock = 0", 1, "Y"),
    (2, "Critical", "Days of cover < manufacturing lead time", 2, "Y"),
    (3, "Reorder", "Days of cover < safety stock days + lead time", 3, "N"),
    (4, "Healthy", "Days of cover up to 90 days", 4, "N"),
    (5, "Overstock", "Days of cover > 90 days, or stock with no demand in the last 30 days", 5, "Y"),
]
EXPIRY_BUCKETS = [  # (label, sort, lower, upper) on days left
    ("Expired", 1, None, 0), ("0-30 days", 2, 1, 30), ("31-60 days", 3, 31, 60),
    ("61-90 days", 4, 61, 90), ("91-180 days", 5, 91, 180), ("Over 180 days", 6, 181, None),
]
REGION_BY_NAME = {   # exact mapping from WarehouseName prefix
    "Northeast": "Northeast", "Midwest": "Midwest", "Southern": "South",
    "Western": "West", "Southeast": "Southeast", "New England": "New England",
}

# ── Phase 1 SCD2 lookup (same function as dag_02) ──
try:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from dag_02_transform_sdi import lookup_medicine_sk  # noqa: E402
    MED_LOOKUP_SOURCE = "dag_02_transform_sdi.lookup_medicine_sk"
except Exception:                                         # pragma: no cover
    MED_LOOKUP_SOURCE = "local copy of dag_02 lookup_medicine_sk"

    def lookup_medicine_sk(df, date_col, med_df):
        """Copy of Phase 1 dag_02 lookup_medicine_sk (unchanged)."""
        med = med_df[['MedicineSK', 'MedicineID', 'ValidFrom']].copy()
        med['ValidFrom'] = pd.to_datetime(med['ValidFrom']).astype('datetime64[ns]')
        med = med.dropna(subset=['ValidFrom'])
        med = med.sort_values('ValidFrom')
        left = pd.DataFrame({
            '_row': np.arange(len(df)),
            'MedicineID': df['MedicineID'].fillna('__MISSING__').astype(str).to_numpy(),
            '_d': pd.to_datetime(df[date_col], errors='coerce')
                    .fillna(pd.Timestamp('2100-01-01')).astype('datetime64[ns]').to_numpy(),
        })
        res = pd.merge_asof(left.sort_values('_d'), med, left_on='_d', right_on='ValidFrom',
                            by='MedicineID', direction='backward')
        first_version = med.drop_duplicates('MedicineID').set_index('MedicineID')['MedicineSK']
        res['MedicineSK'] = res['MedicineSK'].fillna(res['MedicineID'].map(first_version))
        return res.sort_values('_row')['MedicineSK'].fillna(0).astype(int).to_numpy()


# ──────────────────────────────────────────────
# DDL (CREATE IF NOT EXISTS only)
# ──────────────────────────────────────────────
LINEAGE = """
    SourceBatch       VARCHAR NOT NULL,
    LoadRunID         VARCHAR NOT NULL,
    LoadedAt          TIMESTAMP NOT NULL"""

DDL = {
    "DimWarehouse": """
        CREATE TABLE IF NOT EXISTS DimWarehouse (
            WarehouseSK INTEGER PRIMARY KEY, WarehouseID VARCHAR NOT NULL, WarehouseGLN VARCHAR,
            WarehouseName VARCHAR, Region VARCHAR, WarehouseType VARCHAR, City VARCHAR,
            State VARCHAR, CountryCode VARCHAR, WarehouseTotalCapacityPacks INTEGER,
            LoadedAt TIMESTAMP)""",
    "DimStorageZone": """
        CREATE TABLE IF NOT EXISTS DimStorageZone (
            StorageZoneSK INTEGER PRIMARY KEY, StorageZoneID VARCHAR NOT NULL, WarehouseSK INTEGER,
            WarehouseID VARCHAR, ZoneType VARCHAR, StorageCondition VARCHAR,
            ZoneMinTempC DECIMAL(4,1), ZoneMaxTempC DECIMAL(4,1), LoadedAt TIMESTAMP)""",
    "DimProductionBatch": """
        CREATE TABLE IF NOT EXISTS DimProductionBatch (
            BatchSK INTEGER PRIMARY KEY, ProductionBatchID VARCHAR NOT NULL,
            ManufacturingOrderID VARCHAR, MedicineID VARCHAR, PlantID VARCHAR, PlantName VARCHAR,
            PlantGLN VARCHAR, OrderDate DATE, ManufactureDate DATE, BatchReleaseDate DATE,
            BatchExpiryDate DATE, ShelfLifeAtReleaseDays INTEGER, DemandSignalSource VARCHAR,
            PlanningRunType VARCHAR, ManufacturingPriority VARCHAR, BatchStatus VARCHAR,
            QualityTestStatus VARCHAR, DeviationFlag VARCHAR, DeviationCategory VARCHAR,
            DelayDays INTEGER, DelayReason VARCHAR, YieldPct DECIMAL(5,2),
            ReleasedQuantityPacks INTEGER, CostPerReleasedPackPKR DECIMAL(12,4),
            SourceBatch VARCHAR, LoadedAt TIMESTAMP)""",
    "DimCarrier": """
        CREATE TABLE IF NOT EXISTS DimCarrier (
            CarrierSK INTEGER PRIMARY KEY, CarrierID VARCHAR NOT NULL, CarrierName VARCHAR,
            TransportMode VARCHAR, LoadedAt TIMESTAMP)""",
    "DimInventoryProfile": """
        CREATE TABLE IF NOT EXISTS DimInventoryProfile (
            InventoryProfileSK INTEGER PRIMARY KEY, InventoryStatus VARCHAR,
            WarehouseActivityStatus VARCHAR, CycleCountPerformedFlag VARCHAR,
            ExpiryRiskBucket VARCHAR, ExpiryBucketSortOrder INTEGER, LoadedAt TIMESTAMP)""",
    "DimDeliveryProfile": """
        CREATE TABLE IF NOT EXISTS DimDeliveryProfile (
            DeliveryProfileSK INTEGER PRIMARY KEY, OnTimeDeliveryFlag VARCHAR,
            InFullDeliveryFlag VARCHAR, OTIFFlag VARCHAR, ColdChainRequiredFlag VARCHAR,
            TemperatureMonitoringRequiredFlag VARCHAR, TemperatureExcursionFlag VARCHAR,
            DeliveryExceptionReason VARCHAR, LoadedAt TIMESTAMP)""",
    "DimStockStatus": """
        CREATE TABLE IF NOT EXISTS DimStockStatus (
            StockStatusSK INTEGER PRIMARY KEY, StockStatus VARCHAR NOT NULL, StatusRule VARCHAR,
            SortOrder INTEGER, IsAlert VARCHAR)""",
    "FactReplenishment": f"""
        CREATE TABLE IF NOT EXISTS FactReplenishment (
            ReplenishmentSK BIGINT, DispatchDateSK INTEGER, PromisedDeliveryDateSK INTEGER,
            ActualDeliveryDateSK INTEGER, MedicineSK INTEGER, WarehouseSK INTEGER, BatchSK INTEGER,
            CarrierSK INTEGER, DeliveryProfileSK INTEGER,
            ShippedQuantityPacks INTEGER, ReceivedQuantityPacks INTEGER, DamagedQuantityPacks INTEGER,
            ShortQuantityPacks INTEGER, DistanceMiles INTEGER, TransitHours INTEGER,
            FreightCostPKR DECIMAL(14,2), FreightCostPerPackPKR DECIMAL(12,4),
            DeliveryDelayDays INTEGER, ReleaseToDeliveryDays INTEGER, ShelfLifeAtReceiptDays INTEGER,
            ShelfLifeAtReceiptPct DECIMAL(5,2),
            ShipmentID VARCHAR, ShipmentLineNumber SMALLINT, SSCC18 VARCHAR, SealNumber VARCHAR,
            MedicineID VARCHAR, DispatchDate DATE, PromisedDeliveryDate DATE, ActualDeliveryDate DATE,
            {LINEAGE})""",
    "FactInventorySnapshot": f"""
        CREATE TABLE IF NOT EXISTS FactInventorySnapshot (
            InventorySnapshotSK BIGINT, SnapshotDateSK INTEGER, BatchExpiryDateSK INTEGER,
            MedicineSK INTEGER, WarehouseSK INTEGER, StorageZoneSK INTEGER, BatchSK INTEGER,
            InventoryProfileSK INTEGER,
            OpeningQuantityPacks INTEGER, ReceivedQuantityPacks INTEGER, PutawayQuantityPacks INTEGER,
            QuarantineQuantityPacks INTEGER, AvailableQuantityPacks INTEGER, ReservedQuantityPacks INTEGER,
            PickedQuantityPacks INTEGER, ShippedQuantityPacks INTEGER, TransferInQuantityPacks INTEGER,
            TransferOutQuantityPacks INTEGER, DamagedQuantityPacks INTEGER, ExpiredQuantityPacks INTEGER,
            AdjustmentQuantityPacks INTEGER, ClosingQuantityPacks INTEGER, CycleCountVariancePacks INTEGER,
            DockToStockHours DECIMAL(5,2), OrderPickingAccuracyPct DECIMAL(5,2),
            AllocatedBinCapacityPacks INTEGER, DaysRemainingShelfLife INTEGER,
            RemainingShelfLifePct DECIMAL(5,2), StockoutFlag SMALLINT, NearExpiryFlag SMALLINT,
            FEFOComplianceFlag SMALLINT, BelowMinShelfLifeFlag SMALLINT, UnitCostPKR DECIMAL(12,4),
            InventoryValuePKR DECIMAL(16,2), AtRiskValuePKR DECIMAL(16,2), ExpiredValuePKR DECIMAL(16,2),
            BinUtilisationPct DECIMAL(7,2),
            InventorySnapshotID VARCHAR, WarehouseLotID VARCHAR, InboundShipmentID VARCHAR,
            InboundShipmentLineNumber SMALLINT,
            MedicineID VARCHAR, WarehouseID VARCHAR, SnapshotDate DATE, BatchExpiryDate DATE,
            {LINEAGE})""",
    "FactStockPosition": f"""
        CREATE TABLE IF NOT EXISTS FactStockPosition (
            SnapshotDateSK INTEGER, WarehouseSK INTEGER, MedicineSK INTEGER, StockStatusSK INTEGER,
            LotCount INTEGER, AvailableQuantityPacks INTEGER, ReservedQuantityPacks INTEGER,
            ClosingQuantityPacks INTEGER, ShippedQuantityPacks INTEGER,
            AvgDailyDemandPacks DECIMAL(10,2), DaysOfCover DECIMAL(10,1), SafetyStockPacks INTEGER,
            ReorderPointPacks INTEGER, OverstockThresholdPacks INTEGER, ShortfallQuantityPacks INTEGER,
            ExcessQuantityPacks INTEGER, InventoryValuePKR DECIMAL(16,2), ExcessValuePKR DECIMAL(16,2),
            StockoutRiskFlag SMALLINT,
            MedicineID VARCHAR, WarehouseID VARCHAR, SnapshotDate DATE,
            {LINEAGE})""",
}

UNKNOWN_ROWS = {
    "DimWarehouse": "INSERT INTO DimWarehouse (WarehouseSK, WarehouseID, WarehouseName, Region, WarehouseType, "
                    "City, State, CountryCode) SELECT 0, 'UNKNOWN', 'Unknown warehouse', 'Unknown', 'Unknown', "
                    "'Unknown', 'NA', 'NA' WHERE NOT EXISTS (SELECT 1 FROM DimWarehouse WHERE WarehouseSK = 0)",
    "DimStorageZone": "INSERT INTO DimStorageZone (StorageZoneSK, StorageZoneID, WarehouseSK, ZoneType, "
                      "StorageCondition) SELECT 0, 'UNKNOWN', 0, 'Unknown', 'Unknown' "
                      "WHERE NOT EXISTS (SELECT 1 FROM DimStorageZone WHERE StorageZoneSK = 0)",
    "DimProductionBatch": "INSERT INTO DimProductionBatch (BatchSK, ProductionBatchID, PlantID, PlantName, "
                          "BatchStatus, QualityTestStatus) SELECT 0, 'UNKNOWN', 'UNKNOWN', 'Unknown plant', "
                          "'Unknown', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimProductionBatch WHERE BatchSK = 0)",
    "DimCarrier": "INSERT INTO DimCarrier (CarrierSK, CarrierID, CarrierName, TransportMode) "
                  "SELECT 0, 'UNKNOWN', 'Unknown carrier', 'Unknown' "
                  "WHERE NOT EXISTS (SELECT 1 FROM DimCarrier WHERE CarrierSK = 0)",
    "DimInventoryProfile": "INSERT INTO DimInventoryProfile (InventoryProfileSK, InventoryStatus, "
                           "WarehouseActivityStatus, CycleCountPerformedFlag, ExpiryRiskBucket, "
                           "ExpiryBucketSortOrder) SELECT 0, 'Unknown', 'Unknown', 'N', 'Unknown', 0 "
                           "WHERE NOT EXISTS (SELECT 1 FROM DimInventoryProfile WHERE InventoryProfileSK = 0)",
    "DimDeliveryProfile": "INSERT INTO DimDeliveryProfile (DeliveryProfileSK, OnTimeDeliveryFlag, "
                          "InFullDeliveryFlag, OTIFFlag, ColdChainRequiredFlag, TemperatureMonitoringRequiredFlag, "
                          "TemperatureExcursionFlag, DeliveryExceptionReason) SELECT 0, 'N', 'N', 'N', 'N', 'N', "
                          "'N', 'Unknown' WHERE NOT EXISTS (SELECT 1 FROM DimDeliveryProfile WHERE DeliveryProfileSK = 0)",
    "DimStockStatus": "INSERT INTO DimStockStatus SELECT 0, 'Unknown', 'No status', 0, 'N' "
                      "WHERE NOT EXISTS (SELECT 1 FROM DimStockStatus WHERE StockStatusSK = 0)",
}

INV_DIMS = ["DimWarehouse", "DimStorageZone", "DimProductionBatch", "DimCarrier",
            "DimInventoryProfile", "DimDeliveryProfile", "DimStockStatus"]
INV_FACTS = ["FactReplenishment", "FactInventorySnapshot", "FactStockPosition"]


# ──────────────────────────────────────────────
# DAG
# ──────────────────────────────────────────────
default_args = {
    "owner": "clarity_pharma",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

dag = DAG(
    dag_id="dag_05_inv_transform",
    default_args=default_args,
    description="INV: staging -> DuckDB inventory star schema (insert only, option B keys)",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["inv", "transform", "duckdb", "star_schema"],
)


# ══════════════════════════════════════════════
# Helpers
# ══════════════════════════════════════════════
def get_wave(context):
    conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}
    wave = conf.get("batch_folder", Variable.get("current_batch", default_var="batch_1"))
    if wave not in WAVES:
        raise AirflowException(f"batch_folder must be one of {WAVES}, got {wave!r}")
    return wave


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


def staging(sql, **params):
    return pd.read_sql(text(sql), pg(), params=params)


def flag01(s):
    return s.astype("string").str.strip().str.upper().isin(["Y", "1", "1.0", "TRUE", "YES"]).astype("int16")


def flagYN(s):
    return np.where(flag01(s) == 1, "Y", "N")


def days_between(later, earlier):
    return (pd.to_datetime(later) - pd.to_datetime(earlier)).dt.days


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
        status = "PASS" if failed == 0 else ("FAIL" if severity == "ERROR" else
                                             "INFO" if severity == "INFO" else "WARN")
        self.rows.append({"RunID": self.run_id, "Stage": self.stage, "Wave": self.wave, "Object": obj,
                          "CheckName": name, "Severity": severity, "Status": status,
                          "FailedRows": failed, "TotalRows": None if total is None else int(total),
                          "Detail": str(detail)[:500],
                          "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        tag = {"PASS": "  ok ", "FAIL": "FAIL ", "WARN": "warn ", "INFO": "info "}[status]
        tot = "" if total is None else f" / {int(total):,}"
        print(f"[{tag}] {obj:22s} {name:55s} {failed:>9,}{tot}{' | ' + str(detail) if detail else ''}")

    def finish(self):
        append_csv("inv_dwh_check_metrics", self.rows)
        append_pg("inv_dwh_check_metrics", self.rows)
        fails = [r for r in self.rows if r["Status"] == "FAIL"]
        warns = sum(r["Status"] == "WARN" for r in self.rows)
        print(f"\n--- {self.stage} {self.wave}: {len(self.rows) - len(fails) - warns} passed/info, "
              f"{warns} warnings, {len(fails)} errors ---")
        if fails:
            raise AirflowException(f"{len(fails)} ERROR checks failed in {self.stage} for {self.wave}:\n"
                                   + "\n".join(f"  {r['Object']}: {r['CheckName']} ({r['FailedRows']}) "
                                               f"{r['Detail']}" for r in fails))


def log_transform(run_id, wave, obj, rows_in, inserted, skipped, secs, note=""):
    row = {"RunID": run_id, "Wave": wave, "Object": obj, "RowsIn": int(rows_in),
           "RowsInserted": int(inserted), "RowsAlreadyLoaded": int(skipped),
           "LoadTimeSec": round(secs, 2), "Note": note[:300],
           "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
    append_csv("inv_transform_metrics", [row])
    append_pg("inv_transform_metrics", [row])


def date_lookup(con):
    d = con.execute("SELECT DateSK, FullDate FROM DimDate WHERE DateSK <> 0").df()
    return dict(zip(pd.to_datetime(d.FullDate).dt.date, d.DateSK.astype(int)))


def map_date(series, dmap):
    return pd.to_datetime(series).dt.date.map(dmap).fillna(0).astype(int)


def medicine_versions(con):
    return con.execute(
        "SELECT MedicineSK, MedicineID, ValidFrom, ValidTo, UnitCostPKR FROM DimMedicine WHERE MedicineSK <> 0").df()


def master_policy():
    """Latest master_data version per medicine (Phase 1 staging may hold one copy per wave)."""
    m = staging('SELECT "MedicineID", "EffectiveFromDate", "SafetyStockDays", "ManufacturingLeadTimeDays", '
                '"MinimumRemainingShelfLifeDays" FROM master_data')
    eff = pd.to_datetime(m.EffectiveFromDate, format="ISO8601", errors="coerce")
    eff = eff.fillna(pd.to_datetime(m.EffectiveFromDate, format="mixed", dayfirst=True, errors="coerce"))
    m = m.assign(_eff=eff).sort_values(["MedicineID", "_eff"]).drop_duplicates("MedicineID", keep="last")
    return m.set_index("MedicineID")


def next_sk(con, table, col):
    return int(con.execute(f"SELECT COALESCE(MAX({col}), 0) FROM {table}").fetchone()[0]) + 1


def _norm(s):
    """Compare values from pandas and DuckDB on equal terms (dates, numbers, text)."""
    s = pd.Series(s)
    if "date" in str(s.dtype) or s.map(lambda v: hasattr(v, "year")).any():
        return pd.to_datetime(s, errors="coerce").dt.strftime("%Y-%m-%d").fillna("")
    num = pd.to_numeric(s, errors="coerce")
    if num.notna().sum() == s.notna().sum():
        return num.round(4).astype(str)
    return s.astype(str).str.strip()


def insert_new(con, table, df, key_cols, sk_col, checks, attr_cols=()):
    """
    Insert rows whose natural key is not in the dimension yet (new SKs = max+1).
    Type 1 attribute differences for existing keys are reported (WARN), not updated.
    """
    existing = con.execute(f"SELECT * FROM {table} WHERE {sk_col} <> 0").df()
    if len(existing):
        m = df.merge(existing[list(key_cols) + list(attr_cols)], on=list(key_cols), how="left",
                     suffixes=("", "__db"), indicator=True)
        new = m[m["_merge"] == "left_only"][df.columns]
        drift = 0
        both = m[m["_merge"] == "both"]
        for c in attr_cols:
            drift += int((_norm(both[c]) != _norm(both[c + "__db"])).sum())
        checks.add(table, "Type 1 attributes unchanged for existing keys", drift, len(df), "WARN",
                   "source attribute changed; existing row kept (no updates in this mart)")
    else:
        new = df
    new = new.copy()
    new.insert(0, sk_col, range(next_sk(con, table, sk_col), next_sk(con, table, sk_col) + len(new)))
    if len(new):
        con.register("_new_dim", new)
        cols = ", ".join(new.columns)
        con.execute(f"INSERT INTO {table} ({cols}) SELECT {cols} FROM _new_dim")
        con.unregister("_new_dim")
    return len(new)


# ══════════════════════════════════════════════
# Task 1: inputs ready?
# ══════════════════════════════════════════════
def check_inputs(**context):
    wave = get_wave(context)
    context["ti"].xcom_push(key="batch_folder", value=wave)
    checks = Checks("check_inputs", wave, context["run_id"])
    print(f"Medicine version lookup: {MED_LOOKUP_SOURCE}")

    for t in ("inv_manufacturing", "inv_deliveries", "inv_warehouse_snapshot"):
        n = staging(f'SELECT "SourceBatch" AS w, COUNT(*) AS n FROM {t} GROUP BY 1').set_index("w").n
        checks.add(t, f"staging has rows for {wave}", 1 if n.get(wave, 0) == 0 else 0, None, "ERROR",
                   f"{int(n.get(wave, 0)):,} rows (run dag_04 for {wave} first)")
    # grain of FactInventorySnapshot is lot x day: no lot twice on one day
    dup_ld = int(staging('''SELECT COALESCE(SUM(c - 1), 0) AS n FROM (SELECT COUNT(*) AS c
                            FROM inv_warehouse_snapshot WHERE "SourceBatch" = :w
                            GROUP BY "WarehouseLotID", "SnapshotDate" HAVING COUNT(*) > 1) x''', w=wave).n[0])
    checks.add("inv_warehouse_snapshot", f"{wave}: one row per lot per day", dup_ld, None, "ERROR",
               "same lot twice on one day: run scripts/repair_dup_lot_days.py --apply" if dup_ld else "")
    n_master = int(staging("SELECT COUNT(*) AS n FROM master_data").n[0])
    checks.add("master_data", "Phase 1 master_data present", 1 if n_master == 0 else 0, None, "ERROR",
               f"{n_master} rows")

    con = duck(read_only=True)
    tables = set(con.execute("SELECT table_name FROM information_schema.tables").df().table_name)
    for t in ("DimMedicine", "DimDate"):
        checks.add(t, "Phase 1 table exists (run dag_02 first)", 0 if t in tables else 1)
    if {"DimMedicine", "DimDate"} <= tables:
        checks.add("DimMedicine", "has Unknown row SK 0",
                   1 - con.execute("SELECT COUNT(*) FROM DimMedicine WHERE MedicineSK = 0").fetchone()[0])
        checks.add("DimDate", "has Unknown row SK 0",
                   1 - con.execute("SELECT COUNT(*) FROM DimDate WHERE DateSK = 0").fetchone()[0])
        checks.add("DimMedicine", "MedicineSK unique",
                   con.execute("SELECT COUNT(*) - COUNT(DISTINCT MedicineSK) FROM DimMedicine").fetchone()[0])
        checks.add("DimDate", "FullDate unique",
                   con.execute("SELECT COUNT(*) - COUNT(DISTINCT FullDate) FROM DimDate").fetchone()[0])
        rng = con.execute("SELECT MIN(FullDate), MAX(FullDate) FROM DimDate WHERE DateSK <> 0").fetchone()
        checks.add("DimDate", "calendar range", 0, None, "INFO", f"{rng[0]} to {rng[1]}")
    if "FactInventorySnapshot" in tables:
        loaded = set(con.execute("SELECT DISTINCT SourceBatch FROM FactInventorySnapshot").df().SourceBatch)
        missing = [w for w in WAVES[:WAVES.index(wave)] if w not in loaded]
        checks.add("FactInventorySnapshot", "earlier waves transformed first", len(missing), None, "ERROR",
                   f"run dag_05 for {', '.join(missing)} first" if missing else f"loaded: {sorted(loaded)}")
    elif wave != "baseline":
        checks.add("FactInventorySnapshot", "earlier waves transformed first", 1, None, "ERROR",
                   "INV mart is empty: run dag_05 for baseline first")
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 2: schema + Unknown rows + seeds
# ══════════════════════════════════════════════
def create_inv_schema(**context):
    wave = context["ti"].xcom_pull(task_ids="check_inputs", key="batch_folder")
    checks = Checks("create_inv_schema", wave, context["run_id"])
    con = duck()
    for t, sql in DDL.items():
        con.execute(sql)
    for t, sql in UNKNOWN_ROWS.items():
        con.execute(sql)
    for sk, status, rule, sort, alert in STOCK_STATUS_SEED:
        con.execute("INSERT INTO DimStockStatus SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS "
                    "(SELECT 1 FROM DimStockStatus WHERE StockStatusSK = ?)", [sk, status, rule, sort, alert, sk])
    sk_cols = {"DimWarehouse": "WarehouseSK", "DimStorageZone": "StorageZoneSK", "DimProductionBatch": "BatchSK",
               "DimCarrier": "CarrierSK", "DimInventoryProfile": "InventoryProfileSK",
               "DimDeliveryProfile": "DeliveryProfileSK", "DimStockStatus": "StockStatusSK"}
    for t, c in sk_cols.items():
        n0 = con.execute(f"SELECT COUNT(*) FROM {t} WHERE {c} = 0").fetchone()[0]
        checks.add(t, "exactly one Unknown row (SK 0)", abs(n0 - 1))
    n_status = con.execute("SELECT COUNT(*) FROM DimStockStatus WHERE StockStatusSK BETWEEN 1 AND 5").fetchone()[0]
    checks.add("DimStockStatus", "5 seeded bands", abs(n_status - 5))
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 3: dimensions (all staging rows so far, insert new keys only)
# ══════════════════════════════════════════════
def load_dimensions(**context):
    wave = context["ti"].xcom_pull(task_ids="check_inputs", key="batch_folder")
    run_id = context["run_id"]
    checks = Checks("load_dimensions", wave, run_id)
    now = datetime.now()
    snap = staging('SELECT DISTINCT "WarehouseID", "WarehouseGLN", "WarehouseName", "WarehouseTotalCapacityPacks", '
                   '"StorageZoneID", "StorageCondition" FROM inv_warehouse_snapshot')
    dlv = staging('SELECT * FROM inv_deliveries')
    mfg = staging('SELECT * FROM inv_manufacturing')
    con = duck()
    t0 = time.time()

    # ── DimWarehouse ──
    wh = snap.groupby("WarehouseID").agg(WarehouseGLN=("WarehouseGLN", "first"),
                                         WarehouseName=("WarehouseName", "first"),
                                         WarehouseTotalCapacityPacks=("WarehouseTotalCapacityPacks", "max"),
                                         n_names=("WarehouseName", "nunique")).reset_index()
    checks.add("DimWarehouse", "one name per WarehouseID", int((wh.n_names > 1).sum()), len(wh))
    loc = (dlv.drop_duplicates("DestinationWarehouseID")
              .set_index("DestinationWarehouseID")[["DestinationCity", "DestinationState", "DestinationCountryCode"]])
    prefix = wh.WarehouseName.str.replace(r" (Distribution Center|Cold Chain Hub)$", "", regex=True).str.strip()
    wh_dim = pd.DataFrame({
        "WarehouseID": wh.WarehouseID, "WarehouseGLN": wh.WarehouseGLN, "WarehouseName": wh.WarehouseName,
        "Region": prefix.map(REGION_BY_NAME).fillna("Unknown"),
        "WarehouseType": np.where(wh.WarehouseName.str.contains("Cold Chain"), "Cold Chain Hub",
                                  "Distribution Center"),
        "City": wh.WarehouseID.map(loc.DestinationCity).fillna("Unknown"),
        "State": wh.WarehouseID.map(loc.DestinationState).fillna("NA"),
        "CountryCode": wh.WarehouseID.map(loc.DestinationCountryCode).fillna("NA"),
        "WarehouseTotalCapacityPacks": wh.WarehouseTotalCapacityPacks.astype(int), "LoadedAt": now})
    checks.add("DimWarehouse", "Region mapped for every warehouse", int((wh_dim.Region == "Unknown").sum()), len(wh_dim))
    checks.add("DimWarehouse", "City/State found in deliveries", int((wh_dim.City == "Unknown").sum()), len(wh_dim))
    n_wh = insert_new(con, "DimWarehouse", wh_dim, ["WarehouseID"], "WarehouseSK", checks,
                      ["WarehouseName", "WarehouseGLN", "WarehouseTotalCapacityPacks"])

    # ── DimStorageZone ──
    wh_sk = con.execute("SELECT WarehouseID, WarehouseSK FROM DimWarehouse WHERE WarehouseSK <> 0").df() \
        .set_index("WarehouseID").WarehouseSK
    z = snap.drop_duplicates("StorageZoneID")[["StorageZoneID", "StorageCondition"]].copy()
    n_zone_cond = snap.groupby("StorageZoneID").StorageCondition.nunique()
    checks.add("DimStorageZone", "one StorageCondition per zone", int((n_zone_cond > 1).sum()), len(n_zone_cond))
    parts = z.StorageCondition.str.extract(r"(-?\d+(?:\.\d+)?)\s*-\s*(-?\d+(?:\.\d+)?)")
    z_dim = pd.DataFrame({
        "StorageZoneID": z.StorageZoneID, "WarehouseID": z.StorageZoneID.str.split("-").str[0],
        "ZoneType": z.StorageZoneID.str.split("-").str[1].map({"AMB": "Ambient", "COLD": "Cold"}).fillna("Unknown"),
        "StorageCondition": z.StorageCondition,
        "ZoneMinTempC": pd.to_numeric(parts[0], errors="coerce"),
        "ZoneMaxTempC": pd.to_numeric(parts[1], errors="coerce"), "LoadedAt": now})
    z_dim.insert(1, "WarehouseSK", z_dim.WarehouseID.map(wh_sk).fillna(0).astype(int))
    checks.add("DimStorageZone", "zone maps to a warehouse", int((z_dim.WarehouseSK == 0).sum()), len(z_dim))
    checks.add("DimStorageZone", "ZoneType parsed (AMB/COLD)", int((z_dim.ZoneType == "Unknown").sum()), len(z_dim))
    checks.add("DimStorageZone", "temperatures parsed", int(z_dim.ZoneMinTempC.isna().sum()), len(z_dim))
    n_zone = insert_new(con, "DimStorageZone", z_dim, ["StorageZoneID"], "StorageZoneSK", checks,
                        ["StorageCondition"])

    # ── DimProductionBatch ──
    plants = dlv.drop_duplicates("OriginPlantID").set_index("OriginPlantID")
    m = mfg.copy()
    b_dim = pd.DataFrame({
        "ProductionBatchID": m.ProductionBatchID, "ManufacturingOrderID": m.ManufacturingOrderID,
        "MedicineID": m.MedicineID, "PlantID": m.PlantID,
        "PlantName": m.PlantID.map(plants.OriginPlantName).fillna("Unknown plant"),
        "PlantGLN": m.PlantID.map(plants.OriginPlantGLN),
        "OrderDate": m.OrderDate, "ManufactureDate": m.ActualCompletionDate,
        "BatchReleaseDate": m.BatchReleaseDate, "BatchExpiryDate": m.ExpiryDate,
        "ShelfLifeAtReleaseDays": days_between(m.ExpiryDate, m.BatchReleaseDate),
        "DemandSignalSource": m.DemandSignalSource, "PlanningRunType": m.PlanningRunType,
        "ManufacturingPriority": m.ManufacturingPriority, "BatchStatus": m.BatchStatus,
        "QualityTestStatus": m.QualityTestStatus, "DeviationFlag": flagYN(m.DeviationFlag),
        "DeviationCategory": m.DeviationCategory.fillna("None"), "DelayDays": m.DelayDays,
        "DelayReason": m.DelayReason.fillna("No delay"), "YieldPct": m.YieldPct,
        "ReleasedQuantityPacks": m.ReleasedQuantityPacks,
        "CostPerReleasedPackPKR": (pd.to_numeric(m.CostPerReleasedPackUSD) * USD_TO_PKR).round(4),
        "SourceBatch": m.SourceBatch, "LoadedAt": now})
    checks.add("DimProductionBatch", "plant name found", int((b_dim.PlantName == "Unknown plant").sum()), len(b_dim))
    checks.add("DimProductionBatch", "expiry after release", int((b_dim.ShelfLifeAtReleaseDays <= 0).sum()), len(b_dim))
    checks.add("DimProductionBatch", "cost null only on Rejected batches",
               int((b_dim.CostPerReleasedPackPKR.isna() & (b_dim.BatchStatus != "Rejected")).sum()), len(b_dim),
               "WARN", f"{int(b_dim.CostPerReleasedPackPKR.isna().sum())} null costs -> DimMedicine.UnitCostPKR")
    n_batch = insert_new(con, "DimProductionBatch", b_dim, ["ProductionBatchID"], "BatchSK", checks,
                         ["MedicineID", "BatchExpiryDate"])

    # ── DimCarrier ──
    c = dlv.groupby("CarrierID").agg(CarrierName=("CarrierName", "first"), TransportMode=("TransportMode", "first"),
                                     n=("CarrierName", "nunique")).reset_index()
    checks.add("DimCarrier", "one name per CarrierID", int((c.n > 1).sum()), len(c))
    n_car = insert_new(con, "DimCarrier", c.drop(columns="n").assign(LoadedAt=now), ["CarrierID"], "CarrierSK",
                       checks, ["CarrierName", "TransportMode"])

    # ── DimDeliveryProfile (junk) ──
    dp = delivery_profile_attrs(dlv).drop_duplicates().assign(LoadedAt=now)
    n_dp = insert_new(con, "DimDeliveryProfile", dp, DELIVERY_PROFILE_COLS, "DeliveryProfileSK", checks)

    # ── DimInventoryProfile (junk): every combination the snapshots can produce ──
    ip_src = staging('SELECT DISTINCT "InventoryStatus", "WarehouseActivityStatus", "CycleCountPerformedFlag" '
                     'FROM inv_warehouse_snapshot')
    ip = (ip_src.assign(CycleCountPerformedFlag=flagYN(ip_src.CycleCountPerformedFlag)).drop_duplicates()
          .merge(pd.DataFrame([(b, s) for b, s, _, _ in EXPIRY_BUCKETS],
                              columns=["ExpiryRiskBucket", "ExpiryBucketSortOrder"]), how="cross")
          .assign(LoadedAt=now))
    n_ip = insert_new(con, "DimInventoryProfile", ip, INVENTORY_PROFILE_COLS, "InventoryProfileSK", checks)

    # dimension integrity
    for t, nk, sk in (("DimWarehouse", "WarehouseID", "WarehouseSK"), ("DimStorageZone", "StorageZoneID", "StorageZoneSK"),
                      ("DimProductionBatch", "ProductionBatchID", "BatchSK"), ("DimCarrier", "CarrierID", "CarrierSK")):
        dup_nk = con.execute(f"SELECT COUNT(*) - COUNT(DISTINCT {nk}) FROM {t}").fetchone()[0]
        dup_sk = con.execute(f"SELECT COUNT(*) - COUNT(DISTINCT {sk}) FROM {t}").fetchone()[0]
        checks.add(t, f"{nk} unique", dup_nk)
        checks.add(t, f"{sk} unique", dup_sk)
    for t, cols in (("DimDeliveryProfile", DELIVERY_PROFILE_COLS), ("DimInventoryProfile", INVENTORY_PROFILE_COLS)):
        cl = ", ".join(cols)
        checks.add(t, "attribute combination unique",
                   con.execute(f"SELECT COUNT(*) - (SELECT COUNT(*) FROM (SELECT DISTINCT {cl} FROM {t}) x) "
                               f"FROM {t}").fetchone()[0])
    n_batch_dim = con.execute("SELECT COUNT(*) FROM DimProductionBatch WHERE BatchSK <> 0").fetchone()[0]
    n_batch_stg = mfg.ProductionBatchID.nunique()
    checks.add("DimProductionBatch", "every staging batch in dim", max(0, n_batch_stg - n_batch_dim), n_batch_stg)
    con.close()
    note = f"new rows: wh {n_wh}, zone {n_zone}, batch {n_batch}, carrier {n_car}, deliv.profile {n_dp}, inv.profile {n_ip}"
    print(note)
    log_transform(run_id, wave, "dimensions", len(snap) + len(dlv) + len(mfg),
                  n_wh + n_zone + n_batch + n_car + n_dp + n_ip, 0, time.time() - t0, note)
    checks.finish()


DELIVERY_PROFILE_COLS = ["OnTimeDeliveryFlag", "InFullDeliveryFlag", "OTIFFlag", "ColdChainRequiredFlag",
                         "TemperatureMonitoringRequiredFlag", "TemperatureExcursionFlag", "DeliveryExceptionReason"]
INVENTORY_PROFILE_COLS = ["InventoryStatus", "WarehouseActivityStatus", "CycleCountPerformedFlag", "ExpiryRiskBucket"]


def delivery_profile_attrs(d):
    """Used by both the dim load and the fact lookup, so they always agree."""
    out = pd.DataFrame({c: flagYN(d[c]) for c in DELIVERY_PROFILE_COLS[:-1]})
    out["DeliveryExceptionReason"] = d["DeliveryExceptionReason"].fillna("None").astype(str).str.strip() \
        .replace("", "None").to_numpy()
    return out


def expiry_bucket(days):
    labels = np.full(len(days), "Over 180 days", dtype=object)
    sort = np.full(len(days), 6)
    for label, s, lo, hi in EXPIRY_BUCKETS:
        m = np.ones(len(days), bool)
        if lo is not None:
            m &= days >= lo
        if hi is not None:
            m &= days <= hi
        labels[m], sort[m] = label, s
    return labels, sort


# ══════════════════════════════════════════════
# Task 4: FactReplenishment
# ══════════════════════════════════════════════
def load_fact_replenishment(**context):
    wave = context["ti"].xcom_pull(task_ids="check_inputs", key="batch_folder")
    run_id = context["run_id"]
    checks = Checks("fact_replenishment", wave, run_id)
    t0 = time.time()
    d = staging('SELECT * FROM inv_deliveries WHERE "SourceBatch" = :w', w=wave)
    con = duck()
    loaded = con.execute("SELECT ShipmentID, ShipmentLineNumber FROM FactReplenishment").df()
    key = d.ShipmentID + "#" + d.ShipmentLineNumber.astype(str)
    done = set(loaded.ShipmentID + "#" + loaded.ShipmentLineNumber.astype(str))
    new = d[~key.isin(done)].copy()
    skipped = len(d) - len(new)
    print(f"{len(d):,} staging rows, {skipped:,} already in FactReplenishment, {len(new):,} to load")

    if len(new):
        dmap = date_lookup(con)
        meds = medicine_versions(con)
        b = con.execute("SELECT BatchSK, ProductionBatchID, ManufactureDate, BatchReleaseDate, BatchExpiryDate "
                        "FROM DimProductionBatch WHERE BatchSK <> 0").df().set_index("ProductionBatchID")
        wsk = con.execute("SELECT WarehouseID, WarehouseSK FROM DimWarehouse").df().set_index("WarehouseID").WarehouseSK
        csk = con.execute("SELECT CarrierID, CarrierSK FROM DimCarrier").df().set_index("CarrierID").CarrierSK
        dp = con.execute(f"SELECT DeliveryProfileSK, {', '.join(DELIVERY_PROFILE_COLS)} FROM DimDeliveryProfile "
                         "WHERE DeliveryProfileSK <> 0").df()

        prof = delivery_profile_attrs(new).merge(dp, on=DELIVERY_PROFILE_COLS, how="left")
        rel = pd.to_datetime(new.ProductionBatchID.map(b.BatchReleaseDate))
        exp = pd.to_datetime(new.ProductionBatchID.map(b.BatchExpiryDate))
        mfd = pd.to_datetime(new.ProductionBatchID.map(b.ManufactureDate))
        actual = pd.to_datetime(new.ActualDeliveryDate)
        r2d = (actual - rel).dt.days
        slr = (exp - actual).dt.days
        total_life = (exp - mfd).dt.days
        slr_pct = 100.0 * slr / total_life.where(total_life > 0)

        checks.add("FactReplenishment", "clamped: ReleaseToDeliveryDays < 0 -> 0", int((r2d < 0).sum()), len(new), "WARN")
        checks.add("FactReplenishment", "clamped: ShelfLifeAtReceiptDays < 0 -> 0", int((slr < 0).sum()), len(new), "WARN")
        checks.add("FactReplenishment", "clamped: ShelfLifeAtReceiptPct outside 0..100",
                   int(((slr_pct < 0) | (slr_pct > 100)).sum()), len(new), "WARN")

        fact = pd.DataFrame({
            "DispatchDateSK": map_date(new.DispatchDate, dmap),
            "PromisedDeliveryDateSK": map_date(new.PromisedDeliveryDate, dmap),
            "ActualDeliveryDateSK": map_date(new.ActualDeliveryDate, dmap),
            "MedicineSK": lookup_medicine_sk(new, "DispatchDate", meds),
            "WarehouseSK": new.DestinationWarehouseID.map(wsk).fillna(0).astype(int).to_numpy(),
            "BatchSK": new.ProductionBatchID.map(b.BatchSK).fillna(0).astype(int).to_numpy(),
            "CarrierSK": new.CarrierID.map(csk).fillna(0).astype(int).to_numpy(),
            "DeliveryProfileSK": prof.DeliveryProfileSK.fillna(0).astype(int).to_numpy(),
            "ShippedQuantityPacks": new.ShippedQuantityPacks, "ReceivedQuantityPacks": new.ReceivedQuantityPacks,
            "DamagedQuantityPacks": new.DamagedQuantityPacks, "ShortQuantityPacks": new.ShortQuantityPacks,
            "DistanceMiles": pd.to_numeric(new.DistanceMiles).round().astype(int),
            "TransitHours": pd.to_numeric(new.TransitHours).round().astype(int),
            "FreightCostPKR": (pd.to_numeric(new.FreightCostUSD) * USD_TO_PKR).round(2),
            "FreightCostPerPackPKR": (pd.to_numeric(new.FreightCostPerPackUSD) * USD_TO_PKR).round(4),
            "DeliveryDelayDays": days_between(new.ActualDeliveryDate, new.PromisedDeliveryDate),
            "ReleaseToDeliveryDays": r2d.clip(lower=0).astype("Int64"),
            "ShelfLifeAtReceiptDays": slr.clip(lower=0).astype("Int64"),
            "ShelfLifeAtReceiptPct": slr_pct.clip(0, 100).round(2),
            "ShipmentID": new.ShipmentID, "ShipmentLineNumber": new.ShipmentLineNumber,
            "SSCC18": new.SSCC18, "SealNumber": new.SealNumber, "MedicineID": new.MedicineID,
            "DispatchDate": new.DispatchDate, "PromisedDeliveryDate": new.PromisedDeliveryDate,
            "ActualDeliveryDate": new.ActualDeliveryDate,
            "SourceBatch": wave, "LoadRunID": run_id, "LoadedAt": datetime.now(),
        })
        fact = fact.sort_values(["DispatchDate", "ShipmentID", "ShipmentLineNumber"]).reset_index(drop=True)
        start = next_sk(con, "FactReplenishment", "ReplenishmentSK")
        fact.insert(0, "ReplenishmentSK", range(start, start + len(fact)))
        _check_fk_zero(checks, "FactReplenishment", fact,
                       error_cols=["WarehouseSK", "BatchSK", "CarrierSK", "DeliveryProfileSK", "MedicineSK"],
                       warn_cols=["DispatchDateSK", "PromisedDeliveryDateSK", "ActualDeliveryDateSK"])
        if any(r["Status"] == "FAIL" for r in checks.rows):
            con.close()
            checks.finish()                                     # raises before inserting
        _insert_fact(con, "FactReplenishment", fact)
    con.close()
    log_transform(run_id, wave, "FactReplenishment", len(d), len(new), skipped, time.time() - t0)
    checks.finish()


def _check_fk_zero(checks, table, fact, error_cols, warn_cols):
    for c in error_cols:
        checks.add(table, f"{c} resolved (not 0/Unknown)", int((fact[c] == 0).sum()), len(fact))
    for c in warn_cols:
        checks.add(table, f"{c} in DimDate (else 0, real date kept)", int((fact[c] == 0).sum()), len(fact), "WARN",
                   "re-key in dag_06 fills it when Phase 1's calendar covers the date")


def _insert_fact(con, table, fact):
    """One transaction: all rows or none."""
    con.register("_fact_new", fact)
    cols = ", ".join(fact.columns)
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(f"INSERT INTO {table} ({cols}) SELECT {cols} FROM _fact_new")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.unregister("_fact_new")
    print(f"inserted {len(fact):,} rows into {table}")


# ══════════════════════════════════════════════
# Task 5: FactInventorySnapshot
# ══════════════════════════════════════════════
def load_fact_inventory_snapshot(**context):
    wave = context["ti"].xcom_pull(task_ids="check_inputs", key="batch_folder")
    run_id = context["run_id"]
    checks = Checks("fact_inventory_snapshot", wave, run_id)
    t0 = time.time()
    s = staging('SELECT * FROM inv_warehouse_snapshot WHERE "SourceBatch" = :w '
                'ORDER BY "SnapshotDate", "InventorySnapshotID"', w=wave)
    con = duck()
    done = set(con.execute("SELECT InventorySnapshotID FROM FactInventorySnapshot").df().InventorySnapshotID)
    new = s[~s.InventorySnapshotID.isin(done)].reset_index(drop=True)
    skipped = len(s) - len(new)
    print(f"{len(s):,} staging rows, {skipped:,} already in FactInventorySnapshot, {len(new):,} to load")

    if len(new):
        dmap = date_lookup(con)
        meds = medicine_versions(con)
        b = con.execute("SELECT BatchSK, ProductionBatchID, ManufactureDate, BatchExpiryDate, CostPerReleasedPackPKR "
                        "FROM DimProductionBatch WHERE BatchSK <> 0").df().set_index("ProductionBatchID")
        wsk = con.execute("SELECT WarehouseID, WarehouseSK FROM DimWarehouse").df().set_index("WarehouseID").WarehouseSK
        zsk = con.execute("SELECT StorageZoneID, StorageZoneSK FROM DimStorageZone").df().set_index("StorageZoneID").StorageZoneSK
        ip = con.execute(f"SELECT InventoryProfileSK, {', '.join(INVENTORY_PROFILE_COLS)} FROM DimInventoryProfile "
                         "WHERE InventoryProfileSK <> 0").df()
        policy = master_policy()

        raw_days = days_between(new.BatchExpiryDate, new.SnapshotDate)
        days = raw_days.clip(lower=0)
        checks.add("FactInventorySnapshot", "clamped: DaysRemainingShelfLife < 0 -> 0", int((raw_days < 0).sum()),
                   len(new), "WARN")
        checks.add("FactInventorySnapshot", "source DaysToExpiry = expiry - snapshot",
                   int((pd.to_numeric(new.DaysToExpiry) != raw_days).sum()), len(new), "WARN", "recomputed from dates")

        mfd = pd.to_datetime(new.ProductionBatchID.map(b.ManufactureDate))
        total_life = (pd.to_datetime(new.BatchExpiryDate) - mfd).dt.days
        rsl_pct = 100.0 * days / total_life.where(total_life > 0)
        checks.add("FactInventorySnapshot", "clamped: RemainingShelfLifePct outside 0..100",
                   int(((rsl_pct < 0) | (rsl_pct > 100)).sum()), len(new), "WARN")

        near = (raw_days <= NEAR_EXPIRY_DAYS).astype("int16")
        src_near = flag01(new.NearExpiryFlag)
        checks.add("FactInventorySnapshot", f"NearExpiryFlag recomputed (<= {NEAR_EXPIRY_DAYS} days)",
                   int((near != src_near).sum()), len(new), "WARN", "rows whose source flag differed")

        med_sk = lookup_medicine_sk(new, "SnapshotDate", meds)
        med_cost = pd.Series(med_sk).map(meds.set_index("MedicineSK").UnitCostPKR)
        batch_cost = new.ProductionBatchID.map(b.CostPerReleasedPackPKR).astype(float)
        unit_cost = batch_cost.fillna(pd.Series(med_cost.to_numpy(), index=new.index).astype(float))
        checks.add("FactInventorySnapshot", "UnitCostPKR fell back to DimMedicine", int(batch_cost.isna().sum()),
                   len(new), "WARN" if batch_cost.isna().any() else "INFO")
        checks.add("FactInventorySnapshot", "UnitCostPKR found", int(unit_cost.isna().sum()), len(new))

        min_life = new.MedicineID.map(policy.MinimumRemainingShelfLifeDays)
        checks.add("FactInventorySnapshot", "MinimumRemainingShelfLifeDays found", int(min_life.isna().sum()), len(new))
        closing = new.ClosingQuantityPacks.astype(float)
        value = (closing * unit_cost).round(2)
        bucket, _ = expiry_bucket(raw_days.to_numpy())
        prof = pd.DataFrame({"InventoryStatus": new.InventoryStatus.to_numpy(),
                             "WarehouseActivityStatus": new.WarehouseActivityStatus.to_numpy(),
                             "CycleCountPerformedFlag": flagYN(new.CycleCountPerformedFlag),
                             "ExpiryRiskBucket": bucket}).merge(ip, on=INVENTORY_PROFILE_COLS, how="left")
        bin_pct = 100.0 * closing / new.AllocatedBinCapacityPacks.where(new.AllocatedBinCapacityPacks > 0)
        checks.add("FactInventorySnapshot", "BinUtilisationPct above 100", int((bin_pct > 100).sum()), len(new), "WARN")

        fact = pd.DataFrame({
            "SnapshotDateSK": map_date(new.SnapshotDate, dmap),
            "BatchExpiryDateSK": map_date(new.BatchExpiryDate, dmap),
            "MedicineSK": med_sk,
            "WarehouseSK": new.WarehouseID.map(wsk).fillna(0).astype(int),
            "StorageZoneSK": new.StorageZoneID.map(zsk).fillna(0).astype(int),
            "BatchSK": new.ProductionBatchID.map(b.BatchSK).fillna(0).astype(int),
            "InventoryProfileSK": prof.InventoryProfileSK.fillna(0).astype(int).to_numpy(),
            **{c: new[c] for c in ["OpeningQuantityPacks", "ReceivedQuantityPacks", "PutawayQuantityPacks",
                                   "QuarantineQuantityPacks", "AvailableQuantityPacks", "ReservedQuantityPacks",
                                   "PickedQuantityPacks", "ShippedQuantityPacks", "TransferInQuantityPacks",
                                   "TransferOutQuantityPacks", "DamagedQuantityPacks", "ExpiredQuantityPacks",
                                   "AdjustmentQuantityPacks", "ClosingQuantityPacks", "CycleCountVariancePacks",
                                   "DockToStockHours", "OrderPickingAccuracyPct", "AllocatedBinCapacityPacks"]},
            "DaysRemainingShelfLife": days.astype(int),
            "RemainingShelfLifePct": rsl_pct.clip(0, 100).round(2),
            "StockoutFlag": flag01(new.StockoutFlag), "NearExpiryFlag": near,
            "FEFOComplianceFlag": flag01(new.FEFOComplianceFlag),
            "BelowMinShelfLifeFlag": (raw_days < min_life).astype("int16"),
            "UnitCostPKR": unit_cost.round(4), "InventoryValuePKR": value,
            "AtRiskValuePKR": np.where((raw_days >= 1) & (raw_days <= AT_RISK_DAYS), value, 0.0),
            "ExpiredValuePKR": (new.ExpiredQuantityPacks.astype(float) * unit_cost).round(2),
            "BinUtilisationPct": bin_pct.round(2),
            "InventorySnapshotID": new.InventorySnapshotID, "WarehouseLotID": new.WarehouseLotID,
            "InboundShipmentID": new.InboundShipmentID, "InboundShipmentLineNumber": new.InboundShipmentLineNumber,
            "MedicineID": new.MedicineID, "WarehouseID": new.WarehouseID,
            "SnapshotDate": new.SnapshotDate, "BatchExpiryDate": new.BatchExpiryDate,
            "SourceBatch": wave, "LoadRunID": run_id, "LoadedAt": datetime.now(),
        })
        start = next_sk(con, "FactInventorySnapshot", "InventorySnapshotSK")
        fact.insert(0, "InventorySnapshotSK", range(start, start + len(fact)))
        _check_fk_zero(checks, "FactInventorySnapshot", fact,
                       error_cols=["SnapshotDateSK", "WarehouseSK", "StorageZoneSK", "BatchSK",
                                   "InventoryProfileSK", "MedicineSK"],
                       warn_cols=["BatchExpiryDateSK"])
        if any(r["Status"] == "FAIL" for r in checks.rows):
            con.close()
            checks.finish()
        _insert_fact(con, "FactInventorySnapshot", fact)
    con.close()
    log_transform(run_id, wave, "FactInventorySnapshot", len(s), len(new), skipped, time.time() - t0)
    checks.finish()


# ══════════════════════════════════════════════
# Task 6: FactStockPosition (aggregated from FactInventorySnapshot)
# ══════════════════════════════════════════════
def load_fact_stock_position(**context):
    wave = context["ti"].xcom_pull(task_ids="check_inputs", key="batch_folder")
    run_id = context["run_id"]
    checks = Checks("fact_stock_position", wave, run_id)
    t0 = time.time()
    policy = master_policy().reset_index()[["MedicineID", "SafetyStockDays", "ManufacturingLeadTimeDays"]]
    con = duck()
    con.register("_policy", policy)
    # daily positions for ALL waves (demand window needs history), then keep this wave's new ones
    pos = con.execute(f"""
        WITH daily AS (
            SELECT SnapshotDate, WarehouseID, MedicineID,
                   ANY_VALUE(SourceBatch)               AS SourceBatch,
                   COUNT(DISTINCT WarehouseLotID)       AS LotCount,
                   SUM(AvailableQuantityPacks)          AS AvailableQuantityPacks,
                   SUM(ReservedQuantityPacks)           AS ReservedQuantityPacks,
                   SUM(ClosingQuantityPacks)            AS ClosingQuantityPacks,
                   SUM(ShippedQuantityPacks)            AS ShippedQuantityPacks,
                   SUM(InventoryValuePKR)               AS InventoryValuePKR
            FROM FactInventorySnapshot
            GROUP BY 1, 2, 3
        ), demand AS (
            SELECT d.*,
                   SUM(ShippedQuantityPacks) OVER (
                       PARTITION BY WarehouseID, MedicineID ORDER BY SnapshotDate
                       RANGE BETWEEN INTERVAL {DEMAND_WINDOW_DAYS - 1} DAYS PRECEDING AND CURRENT ROW
                   ) / {DEMAND_WINDOW_DAYS}.0 AS AvgDailyDemandPacks
            FROM daily d
        )
        SELECT dm.*, p.SafetyStockDays, p.ManufacturingLeadTimeDays
        FROM demand dm LEFT JOIN _policy p USING (MedicineID)
        WHERE dm.SourceBatch = ?
          AND NOT EXISTS (SELECT 1 FROM FactStockPosition f
                          WHERE f.SnapshotDate = dm.SnapshotDate AND f.WarehouseID = dm.WarehouseID
                            AND f.MedicineID = dm.MedicineID)
        ORDER BY SnapshotDate, WarehouseID, MedicineID
    """, [wave]).df()
    con.unregister("_policy")
    n_wave = con.execute("""SELECT COUNT(*) FROM (SELECT DISTINCT SnapshotDate, WarehouseID, MedicineID
                            FROM FactInventorySnapshot WHERE SourceBatch = ?)""", [wave]).fetchone()[0]
    skipped = n_wave - len(pos)
    mixed = con.execute("""SELECT COUNT(*) FROM (SELECT SnapshotDate, WarehouseID, MedicineID
                           FROM FactInventorySnapshot GROUP BY 1,2,3 HAVING COUNT(DISTINCT SourceBatch) > 1)""").fetchone()[0]
    checks.add("FactStockPosition", "each position belongs to one wave", mixed)
    print(f"{n_wave:,} positions for {wave}, {skipped:,} already loaded, {len(pos):,} to load")

    if len(pos):
        checks.add("FactStockPosition", "policy days found in master_data",
                   int(pos.SafetyStockDays.isna().sum() + pos.ManufacturingLeadTimeDays.isna().sum()), len(pos))
        dmap = date_lookup(con)
        meds = medicine_versions(con)
        wsk = con.execute("SELECT WarehouseID, WarehouseSK FROM DimWarehouse").df().set_index("WarehouseID").WarehouseSK
        status_sk = con.execute("SELECT StockStatus, StockStatusSK FROM DimStockStatus").df() \
            .set_index("StockStatus").StockStatusSK

        avail = pos.AvailableQuantityPacks.astype(float)
        demand = pos.AvgDailyDemandPacks.astype(float)
        ss_days = pos.SafetyStockDays.astype(float)
        lt_days = pos.ManufacturingLeadTimeDays.astype(float)
        cover = avail / demand.where(demand > 0)
        status = np.select(
            [avail <= 0, demand <= 0, cover < lt_days, cover < ss_days + lt_days, cover <= OVERSTOCK_DAYS],
            ["Stocked out", "Overstock", "Critical", "Reorder", "Healthy"], default="Overstock")
        rop = (demand * (ss_days + lt_days)).round()
        over_thr = (demand * OVERSTOCK_DAYS).round()
        excess = (avail - over_thr).clip(lower=0)
        closing = pos.ClosingQuantityPacks.astype(float)
        unit_val = pos.InventoryValuePKR.astype(float) / closing.where(closing > 0)

        fact = pd.DataFrame({
            "SnapshotDateSK": map_date(pos.SnapshotDate, dmap),
            "WarehouseSK": pos.WarehouseID.map(wsk).fillna(0).astype(int),
            "MedicineSK": lookup_medicine_sk(pos, "SnapshotDate", meds),
            "StockStatusSK": pd.Series(status).map(status_sk).fillna(0).astype(int),
            "LotCount": pos.LotCount.astype(int),
            "AvailableQuantityPacks": pos.AvailableQuantityPacks.astype(int),
            "ReservedQuantityPacks": pos.ReservedQuantityPacks.astype(int),
            "ClosingQuantityPacks": pos.ClosingQuantityPacks.astype(int),
            "ShippedQuantityPacks": pos.ShippedQuantityPacks.astype(int),
            "AvgDailyDemandPacks": demand.round(2), "DaysOfCover": cover.round(1),
            "SafetyStockPacks": (demand * ss_days).round().astype("Int64"),
            "ReorderPointPacks": rop.astype("Int64"),
            "OverstockThresholdPacks": over_thr.astype("Int64"),
            "ShortfallQuantityPacks": (rop - avail).clip(lower=0).astype("Int64"),
            "ExcessQuantityPacks": excess.astype("Int64"),
            "InventoryValuePKR": pos.InventoryValuePKR.astype(float).round(2),
            "ExcessValuePKR": (excess * unit_val.fillna(0)).round(2),
            "StockoutRiskFlag": np.isin(status, ["Stocked out", "Critical"]).astype("int16"),
            "MedicineID": pos.MedicineID, "WarehouseID": pos.WarehouseID, "SnapshotDate": pos.SnapshotDate,
            "SourceBatch": wave, "LoadRunID": run_id, "LoadedAt": datetime.now(),
        })
        dist = pd.Series(status).value_counts().to_dict()
        checks.add("FactStockPosition", "stock status distribution", 0, len(fact), "INFO", str(dist))
        _check_fk_zero(checks, "FactStockPosition", fact,
                       error_cols=["SnapshotDateSK", "WarehouseSK", "MedicineSK", "StockStatusSK"], warn_cols=[])
        checks.add("FactStockPosition", "AvgDailyDemandPacks >= 0", int((fact.AvgDailyDemandPacks < 0).sum()), len(fact))
        if any(r["Status"] == "FAIL" for r in checks.rows):
            con.close()
            checks.finish()
        _insert_fact(con, "FactStockPosition", fact)
    con.close()
    log_transform(run_id, wave, "FactStockPosition", n_wave, len(pos), skipped, time.time() - t0)
    checks.finish()


# ══════════════════════════════════════════════
# Task 7: reconciliation + integrity checks on the mart
# ══════════════════════════════════════════════
def dq_checks(**context):
    wave = context["ti"].xcom_pull(task_ids="check_inputs", key="batch_folder")
    checks = Checks("dq_checks", wave, context["run_id"])
    con = duck(read_only=True)

    def one(sql, params=None):
        v = con.execute(sql, params or []).fetchone()[0]
        return 0 if v is None else v

    # 1. staging -> fact row counts, every wave loaded so far
    for w in WAVES[:WAVES.index(wave) + 1]:
        for stg, fact, nk in (("inv_deliveries", "FactReplenishment", None),
                              ("inv_warehouse_snapshot", "FactInventorySnapshot", None)):
            n_stg = int(staging(f'SELECT COUNT(*) AS n FROM {stg} WHERE "SourceBatch" = :w', w=w).n[0])
            n_fact = one(f"SELECT COUNT(*) FROM {fact} WHERE SourceBatch = ?", [w])
            checks.add(fact, f"{w}: fact rows = staging rows", abs(n_stg - n_fact), n_stg, "ERROR",
                       f"staging {n_stg:,}, fact {n_fact:,}")
        n_pos = one("SELECT COUNT(*) FROM (SELECT DISTINCT SnapshotDate, WarehouseID, MedicineID "
                    "FROM FactInventorySnapshot WHERE SourceBatch = ?)", [w])
        n_sp = one("SELECT COUNT(*) FROM FactStockPosition WHERE SourceBatch = ?", [w])
        checks.add("FactStockPosition", f"{w}: rows = distinct snapshot positions", abs(n_pos - n_sp), n_pos)

    # 2. measure sums staging = fact (this wave)
    for stg, fact, cols in (
            ("inv_warehouse_snapshot", "FactInventorySnapshot",
             ["OpeningQuantityPacks", "AvailableQuantityPacks", "ClosingQuantityPacks", "ShippedQuantityPacks",
              "ExpiredQuantityPacks", "ReceivedQuantityPacks", "CycleCountVariancePacks"]),
            ("inv_deliveries", "FactReplenishment",
             ["ShippedQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks", "ShortQuantityPacks"])):
        sum_sql = ", ".join('SUM("%s") AS "%s"' % (c, c) for c in cols)
        s_sum = staging(f'SELECT {sum_sql} FROM {stg} WHERE "SourceBatch" = :w', w=wave).iloc[0]
        f_sum = con.execute(f"SELECT {', '.join(f'SUM({c})' for c in cols)} FROM {fact} WHERE SourceBatch = ?",
                            [wave]).fetchone()
        bad = [f"{c}: staging {float(s_sum[c] or 0):,.0f} vs fact {float(v or 0):,.0f}"
               for c, v in zip(cols, f_sum) if abs(float(s_sum[c] or 0) - float(v or 0)) > 0.5]
        checks.add(fact, "measure sums = staging", len(bad), len(cols), "ERROR", "; ".join(bad))
    fr = staging('SELECT SUM("FreightCostUSD") AS f FROM inv_deliveries WHERE "SourceBatch" = :w', w=wave).f[0]
    ff = one("SELECT SUM(FreightCostPKR) FROM FactReplenishment WHERE SourceBatch = ?", [wave])
    checks.add("FactReplenishment", "FreightCostPKR = USD x 280", int(abs(float(fr) * USD_TO_PKR - float(ff)) > 1), 1,
               "ERROR", f"{float(fr) * USD_TO_PKR:,.2f} vs {float(ff):,.2f}")
    sp = con.execute("SELECT SUM(AvailableQuantityPacks), SUM(ClosingQuantityPacks), SUM(InventoryValuePKR) "
                     "FROM FactStockPosition WHERE SourceBatch = ?", [wave]).fetchone()
    fs = con.execute("SELECT SUM(AvailableQuantityPacks), SUM(ClosingQuantityPacks), SUM(InventoryValuePKR) "
                     "FROM FactInventorySnapshot WHERE SourceBatch = ?", [wave]).fetchone()
    checks.add("FactStockPosition", "available / closing / value = lot-level totals",
               int(any(abs(float(a or 0) - float(b or 0)) > 1 for a, b in zip(sp, fs))), 3, "ERROR",
               f"position {sp} vs lots {fs}")

    # 3. natural keys unique in facts
    checks.add("FactInventorySnapshot", "InventorySnapshotID unique",
               one("SELECT COUNT(*) - COUNT(DISTINCT InventorySnapshotID) FROM FactInventorySnapshot"))
    checks.add("FactInventorySnapshot", "InventorySnapshotSK unique",
               one("SELECT COUNT(*) - COUNT(DISTINCT InventorySnapshotSK) FROM FactInventorySnapshot"))
    checks.add("FactReplenishment", "ShipmentID+Line unique",
               one("SELECT COUNT(*) - COUNT(DISTINCT (ShipmentID, ShipmentLineNumber)) FROM FactReplenishment"))
    checks.add("FactStockPosition", "SnapshotDate+Warehouse+Medicine unique",
               one("SELECT COUNT(*) - COUNT(DISTINCT (SnapshotDate, WarehouseID, MedicineID)) FROM FactStockPosition"))
    checks.add("FactInventorySnapshot", "one row per lot per day (WarehouseLotID+SnapshotDate unique)",
               one("SELECT COUNT(*) - COUNT(DISTINCT (WarehouseLotID, SnapshotDate)) FROM FactInventorySnapshot"))
    checks.add("FactStockPosition", "LotCount = distinct lots of the position", one('''
        SELECT COUNT(*) FROM FactStockPosition p JOIN (
            SELECT SnapshotDate, WarehouseID, MedicineID, COUNT(DISTINCT WarehouseLotID) AS n
            FROM FactInventorySnapshot GROUP BY 1, 2, 3) l USING (SnapshotDate, WarehouseID, MedicineID)
        WHERE p.LotCount <> l.n'''))

    # 4. every FK points at an existing dim row (no FK constraints, so check)
    fks = [("FactInventorySnapshot", "WarehouseSK", "DimWarehouse"), ("FactInventorySnapshot", "StorageZoneSK", "DimStorageZone"),
           ("FactInventorySnapshot", "BatchSK", "DimProductionBatch"),
           ("FactInventorySnapshot", "InventoryProfileSK", "DimInventoryProfile"),
           ("FactInventorySnapshot", "MedicineSK", "DimMedicine"), ("FactInventorySnapshot", "SnapshotDateSK", "DimDate"),
           ("FactInventorySnapshot", "BatchExpiryDateSK", "DimDate"),
           ("FactReplenishment", "WarehouseSK", "DimWarehouse"), ("FactReplenishment", "BatchSK", "DimProductionBatch"),
           ("FactReplenishment", "CarrierSK", "DimCarrier"), ("FactReplenishment", "DeliveryProfileSK", "DimDeliveryProfile"),
           ("FactReplenishment", "MedicineSK", "DimMedicine"), ("FactReplenishment", "DispatchDateSK", "DimDate"),
           ("FactStockPosition", "WarehouseSK", "DimWarehouse"), ("FactStockPosition", "MedicineSK", "DimMedicine"),
           ("FactStockPosition", "StockStatusSK", "DimStockStatus"), ("FactStockPosition", "SnapshotDateSK", "DimDate")]
    pk = {"DimWarehouse": "WarehouseSK", "DimStorageZone": "StorageZoneSK", "DimProductionBatch": "BatchSK",
          "DimInventoryProfile": "InventoryProfileSK", "DimMedicine": "MedicineSK", "DimDate": "DateSK",
          "DimCarrier": "CarrierSK", "DimDeliveryProfile": "DeliveryProfileSK", "DimStockStatus": "StockStatusSK"}
    for fact, col, dim in fks:
        n = one(f"SELECT COUNT(*) FROM {fact} f WHERE NOT EXISTS (SELECT 1 FROM {dim} d WHERE d.{pk[dim]} = f.{col})")
        checks.add(fact, f"{col} exists in {dim}", n)

    # 5. option B: the stored key still matches the natural value
    checks.add("FactInventorySnapshot", "MedicineSK is a version of the row's MedicineID", one("""
        SELECT COUNT(*) FROM FactInventorySnapshot f JOIN DimMedicine m ON m.MedicineSK = f.MedicineSK
        WHERE m.MedicineID <> f.MedicineID"""), None, "ERROR", "if this fails after a dag_02 run, run the re-key (dag_06)")
    checks.add("FactInventorySnapshot", "MedicineSK version valid on SnapshotDate", one("""
        SELECT COUNT(*) FROM FactInventorySnapshot f JOIN DimMedicine m ON m.MedicineSK = f.MedicineSK
        WHERE f.SnapshotDate > m.ValidTo
           OR (f.SnapshotDate < m.ValidFrom AND m.ValidFrom > (SELECT MIN(ValidFrom) FROM DimMedicine x
                                                            WHERE x.MedicineID = m.MedicineID))"""))
    checks.add("FactReplenishment", "MedicineSK is a version of the row's MedicineID", one("""
        SELECT COUNT(*) FROM FactReplenishment f JOIN DimMedicine m ON m.MedicineSK = f.MedicineSK
        WHERE m.MedicineID <> f.MedicineID"""))
    checks.add("FactInventorySnapshot", "SnapshotDateSK matches SnapshotDate", one("""
        SELECT COUNT(*) FROM FactInventorySnapshot f JOIN DimDate d ON d.DateSK = f.SnapshotDateSK
        WHERE f.SnapshotDateSK <> 0 AND d.FullDate <> f.SnapshotDate"""))
    checks.add("FactInventorySnapshot", "BatchExpiryDateSK = 0 (beyond DimDate, real date kept)",
               one("SELECT COUNT(*) FROM FactInventorySnapshot WHERE BatchExpiryDateSK = 0"),
               one("SELECT COUNT(*) FROM FactInventorySnapshot"), "WARN")

    # 6. cross-fact: every lot points to a replenishment line, same batch and warehouse
    checks.add("FactInventorySnapshot", "inbound line exists in FactReplenishment", one("""
        SELECT COUNT(*) FROM FactInventorySnapshot s LEFT JOIN FactReplenishment r
          ON r.ShipmentID = s.InboundShipmentID AND r.ShipmentLineNumber = s.InboundShipmentLineNumber
        WHERE r.ShipmentID IS NULL"""))
    checks.add("FactInventorySnapshot", "lot batch/warehouse = replenishment batch/warehouse", one("""
        SELECT COUNT(*) FROM FactInventorySnapshot s JOIN FactReplenishment r
          ON r.ShipmentID = s.InboundShipmentID AND r.ShipmentLineNumber = s.InboundShipmentLineNumber
        WHERE r.BatchSK <> s.BatchSK OR r.WarehouseSK <> s.WarehouseSK"""))

    # 7. derived measures in range
    rng = [("FactInventorySnapshot", "RemainingShelfLifePct NOT BETWEEN 0 AND 100"),
           ("FactInventorySnapshot", "DaysRemainingShelfLife < 0"),
           ("FactInventorySnapshot", "InventoryValuePKR < 0 OR AtRiskValuePKR < 0 OR ExpiredValuePKR < 0"),
           ("FactInventorySnapshot", "AtRiskValuePKR > InventoryValuePKR + 0.01"),
           ("FactInventorySnapshot", "NearExpiryFlag <> CASE WHEN DATEDIFF('day', SnapshotDate, BatchExpiryDate) "
                                     f"<= {NEAR_EXPIRY_DAYS} THEN 1 ELSE 0 END"),
           ("FactInventorySnapshot", "UnitCostPKR IS NULL OR UnitCostPKR <= 0"),
           ("FactReplenishment", "ShelfLifeAtReceiptPct NOT BETWEEN 0 AND 100"),
           ("FactReplenishment", "ReleaseToDeliveryDays < 0 OR ShelfLifeAtReceiptDays < 0"),
           ("FactReplenishment", "DeliveryDelayDays <> DATEDIFF('day', PromisedDeliveryDate, ActualDeliveryDate)"),
           ("FactStockPosition", "ShortfallQuantityPacks < 0 OR ExcessQuantityPacks < 0 OR DaysOfCover < 0"),
           ("FactStockPosition", "StockoutRiskFlag <> CASE WHEN StockStatusSK IN (1, 2) THEN 1 ELSE 0 END"),
           ("FactStockPosition", "StockStatusSK = 1 AND AvailableQuantityPacks > 0")]
    for t, cond in rng:
        checks.add(t, f"no rows where {cond}", one(f"SELECT COUNT(*) FROM {t} WHERE {cond}"))

    # 8. KPI preview (INFO) on the wave's latest SnapshotDate, so the log shows what BI will see
    last = con.execute("SELECT MAX(SnapshotDate) FROM FactStockPosition WHERE SourceBatch = ?", [wave]).fetchone()[0]
    k = con.execute("""SELECT ROUND(100.0 * SUM(StockoutRiskFlag) / COUNT(*), 1), ROUND(SUM(ExcessValuePKR) / 1e6, 2),
                              ROUND(MEDIAN(DaysOfCover), 1)
                       FROM FactStockPosition WHERE SnapshotDate = ?""", [last]).fetchone()
    f = con.execute("""SELECT ROUND(SUM(InventoryValuePKR) / 1e6, 2), ROUND(SUM(AtRiskValuePKR) / 1e6, 2)
                       FROM FactInventorySnapshot WHERE SnapshotDate = ?""", [last]).fetchone()
    w = con.execute("""SELECT ROUND(100.0 * SUM(FEFOComplianceFlag) / COUNT(*), 1),
                              ROUND(100.0 * AVG(NearExpiryFlag), 1)
                       FROM FactInventorySnapshot WHERE SourceBatch = ?""", [wave]).fetchone()
    o = con.execute("""SELECT ROUND(100.0 * AVG(CASE WHEN p.OTIFFlag = 'Y' THEN 1 ELSE 0 END), 1)
                       FROM FactReplenishment r JOIN DimDeliveryProfile p USING (DeliveryProfileSK)
                       WHERE r.SourceBatch = ?""", [wave]).fetchone()
    checks.add("KPI preview", "values for this wave", 0, None, "INFO",
               f"as of {last}: stockout risk {k[0]}%, median days of cover {k[2]}, excess value PKR {k[1]}M, "
               f"stock value PKR {f[0]}M, at-risk (<=90d) PKR {f[1]}M | whole wave: FEFO {w[0]}%, "
               f"near-expiry lot-days {w[1]}%, OTIF {o[0]}%")
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task definitions
# ══════════════════════════════════════════════
t_check = PythonOperator(task_id="check_inputs", python_callable=check_inputs, dag=dag)
t_schema = PythonOperator(task_id="create_inv_schema", python_callable=create_inv_schema, dag=dag)
t_dims = PythonOperator(task_id="load_dimensions", python_callable=load_dimensions, dag=dag)
t_repl = PythonOperator(task_id="load_fact_replenishment", python_callable=load_fact_replenishment, dag=dag)
t_snap = PythonOperator(task_id="load_fact_inventory_snapshot", python_callable=load_fact_inventory_snapshot, dag=dag)
t_pos = PythonOperator(task_id="load_fact_stock_position", python_callable=load_fact_stock_position, dag=dag)
t_dq = PythonOperator(task_id="dq_checks", python_callable=dq_checks, dag=dag)

# DuckDB has one writer, so the loads run one after another.
# check_inputs → create_inv_schema → load_dimensions → FactReplenishment → FactInventorySnapshot
#              → FactStockPosition → dq_checks
def trigger_dag_06(**context):
    """Step 5: hand over to dag_06 (chain runs only, run_inv on)."""
    wave = context["ti"].xcom_pull(task_ids="check_inputs", key="batch_folder")
    trigger_next(context, "dag_06_inv_rekey_kpis", wave)


t_next = PythonOperator(task_id="trigger_dag_06", python_callable=trigger_dag_06, retries=0, dag=dag)

t_check >> t_schema >> t_dims >> t_repl >> t_snap >> t_pos >> t_dq >> t_next
