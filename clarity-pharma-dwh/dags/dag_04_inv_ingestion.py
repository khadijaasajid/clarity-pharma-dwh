"""
DAG 04 - Inventory (INV) Batch Ingestion
========================================
Phase 2, step 2. Loads the three inventory source files for one wave from
data/inv/<wave>/ (built by scripts/build_inv_sources.py) into new PostgreSQL
staging tables. Same pattern as dag_01: FileSensor -> checks -> pandas load
-> metrics. Phase 1 tables and DAGs are not touched.

  02_manufacturing_data          -> public.inv_manufacturing      (PK ProductionBatchID)
  03_manufacturer_delivery_data  -> public.inv_deliveries         (PK ShipmentID + ShipmentLineNumber)
  04_warehouse_data              -> public.inv_warehouse_snapshot (PK InventorySnapshotID)

Safety rules (project rule: never wipe data):
  * CREATE TABLE / INDEX IF NOT EXISTS only. No DROP, no TRUNCATE, no replace.
  * Inserts only, with ON CONFLICT DO NOTHING on the primary key.
  * Re-running a wave inserts 0 rows (idempotent). If a row that is already
    loaded has CHANGED in the source file (different RowHash) the task fails
    instead of silently keeping or overwriting it.
  * Bad rows are never dropped silently: they are appended to
    public.rejected_rows (same table and columns as dag_01).

Data quality checks (fail loudly on ERROR, log everything):
  1. wait_for_inv_files      FileSensor on data/inv/<wave>/04_warehouse_data.*
  2. run_source_checks       full Step 1 checker (about 148 checks) on the files
  3. prepare_staging         creates tables if missing, checks earlier waves are loaded
  4. load_* (3 in parallel)  per table:
       - row-level validation (nulls, dates, numbers, ID formats) -> rejected_rows
       - reconciliation: rows read = valid + rejected
       - no duplicate IDs inside the file
       - ID collision with another wave already in staging -> ERROR
       - already loaded + same hash -> skipped; changed hash -> ERROR
       - inserted = expected new rows
       - after insert: staging rows for this wave = valid rows in file,
         column sums of every quantity/amount column match the file,
         key columns not null in staging
  5. post_load_checks        cross-table checks inside staging (cumulative):
       FKs 03->02, 04->02, 04->03 line, medicine in master_data, warehouse /
       batch / medicine consistent between 04, 03 and 02, one batch per lot,
       date windows per wave, per-wave counts vs files
  6. storage_metrics         row counts and sizes of the INV staging tables

Metrics (append only):
  CSV (picked up by Phase 1's Grafana sync): data/exports/ingestion_metrics.csv,
      validation_metrics.csv, storage_metrics.csv  (same columns as dag_01)
  Postgres + CSV (new):  inv_load_reconciliation, inv_staging_check_metrics,
      inv_source_check_metrics

Trigger:
  {"batch_folder": "baseline"} / {"batch_folder": "batch_1"} / {"batch_folder": "batch_2"}
  Waves must be loaded in that order (checked in prepare_staging).

Step 5 (chain, only when the Airflow Variable run_inv is "true"):
  dag_03 (SDI) -> dag_04 -> dag_05 -> dag_06
  0. prepare_inv_folder   builds data/inv/<wave> with the Step 1 fixer
                          (build_inv_sources.build_wave) if it does not exist yet;
                          an existing folder is never touched
  7. trigger_dag_05       starts dag_05 for the same wave, only for runs started
                          by the chain (conf "chain": true) and while run_inv is on.
                          A manual trigger loads the wave and stops, as before.
"""

import hashlib
import os
import sys
import time
import uuid
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from sqlalchemy import create_engine, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────
DATA_DIR = "/opt/airflow/data"
INV_DIR = os.path.join(DATA_DIR, "inv")
SCRIPTS_DIR = "/opt/airflow/scripts"
METRICS_DIR = os.path.join(DATA_DIR, "exports")
STAGING_CONN = os.environ.get(
    "STAGING_DB_CONN",
    "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging",
)
WAVES = ["baseline", "batch_1", "batch_2"]
WAVE_WINDOWS = {                       # SnapshotDate / DispatchDate window per wave
    "baseline": ("2023-01-01", "2026-01-31"),
    "batch_1": ("2026-01-01", "2026-06-30"),
    "batch_2": ("2026-07-01", "2026-12-31"),
}
VALID_DATE_MIN = pd.Timestamp("2020-01-01")
VALID_DATE_MAX = pd.Timestamp("2035-12-31")   # INV expiry dates reach 2029+

if SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_DIR)

# Baseline batches look like B23-PLT01-000001, dag_00 batches like PB-2026-00001
BATCH_ID = r"^(B\d{2}-PLT\d{2}-\d{6}|PB-\d{4}-\d{5})$"

LINEAGE_COLS = ["SourceBatch", "SourceFile", "LoadRunID", "LoadedAt", "RowHash"]


# ──────────────────────────────────────────────
# Table specs: every source column is kept in staging (raw layer),
# with explicit types. Code values (GTIN/GLN/SSCC) are text, zero padded.
# ──────────────────────────────────────────────
def _cols(spec):
    return [c.strip() for c in spec.split(",") if c.strip()]


TABLES = {
    "inv_manufacturing": {
        "stem": "02_manufacturing_data",
        "pk": ["ProductionBatchID"],
        "text": _cols("ManufacturingOrderID, ProductionBatchID, MedicineID, PlantID, DemandSignalSource,"
                      "PlanningRunType, ManufacturingPriority, BatchStatus, QualityTestStatus,"
                      "DelayReason, DeviationFlag, DeviationCategory, SourceSystem, RecordCreatedTimestampUTC"),
        "codes": {"GTIN14": 14},
        "dates": _cols("OrderDate, PlannedStartDate, PlannedCompletionDate, ActualStartDate,"
                       "ActualCompletionDate, QualitySampleDate, BatchReleaseDate, ExpiryDate"),
        "ints": _cols("PlannedQuantityPacks, ActualQuantityPacks, RejectedQuantityPacks,"
                      "ReleasedQuantityPacks, StandardBatchSizePacks, ManufacturingLeadTimeDays, DelayDays"),
        "nums": _cols("YieldPct, SetupHours, RunHours, DowntimeHours, LaborCostUSD, MaterialCostUSD,"
                      "OverheadCostUSD, TotalManufacturingCostUSD, CostPerReleasedPackUSD"),
        "not_null": _cols("ProductionBatchID, ManufacturingOrderID, MedicineID, PlantID,"
                          "BatchReleaseDate, ExpiryDate, BatchStatus"),
        "non_negative": _cols("ReleasedQuantityPacks, RejectedQuantityPacks, ActualQuantityPacks, DelayDays"),
        "id_patterns": {"ProductionBatchID": BATCH_ID, "MedicineID": r"^MED\d{3}$"},
    },
    "inv_deliveries": {
        "stem": "03_manufacturer_delivery_data",
        "pk": ["ShipmentID", "ShipmentLineNumber"],
        "text": _cols("ShipmentID, ManufacturingOrderID, ProductionBatchID, MedicineID, OriginPlantID,"
                      "OriginPlantName, DestinationWarehouseID, DestinationWarehouseName, DestinationCity,"
                      "DestinationState, DestinationCountryCode, CarrierID, CarrierName, TransportMode,"
                      "ColdChainRequiredFlag, ShipmentStatus, OnTimeDeliveryFlag, InFullDeliveryFlag,"
                      "OTIFFlag, SealNumber, TemperatureMonitoringRequiredFlag, TemperatureExcursionFlag,"
                      "ProofOfDeliveryFlag, DeliveryExceptionReason, EPCISEventType, SourceSystem"),
        "codes": {"SSCC18": 18, "GTIN14": 14, "OriginPlantGLN": 13, "DestinationWarehouseGLN": 13},
        "dates": _cols("DispatchDate, PromisedDeliveryDate, ActualDeliveryDate"),
        "ints": _cols("ShipmentLineNumber, ShippedQuantityPacks, ReceivedQuantityPacks,"
                      "DamagedQuantityPacks, ShortQuantityPacks"),
        "nums": _cols("DistanceMiles, TransitHours, FreightCostUSD, FreightCostPerPackUSD"),
        "not_null": _cols("ShipmentID, ShipmentLineNumber, ProductionBatchID, MedicineID,"
                          "DestinationWarehouseID, CarrierID, DispatchDate, PromisedDeliveryDate,"
                          "ActualDeliveryDate"),
        "non_negative": _cols("ShippedQuantityPacks, ReceivedQuantityPacks, DamagedQuantityPacks,"
                              "ShortQuantityPacks, DistanceMiles, TransitHours, FreightCostUSD"),
        "id_patterns": {"ShipmentID": r"^MFG-SHP-\d{7}$", "ProductionBatchID": BATCH_ID,
                        "MedicineID": r"^MED\d{3}$", "DestinationWarehouseID": r"^WH\d{3}$"},
    },
    "inv_warehouse_snapshot": {
        "stem": "04_warehouse_data",
        "pk": ["InventorySnapshotID"],
        "text": _cols("InventorySnapshotID, WarehouseLotID, InboundShipmentID, ProductionBatchID,"
                      "MedicineID, WarehouseID, WarehouseName, StorageZoneID, StorageCondition,"
                      "InventoryStatus, StockoutFlag, NearExpiryFlag, FEFOComplianceFlag,"
                      "CycleCountPerformedFlag, WarehouseActivityStatus, SourceSystem"),
        "codes": {"GTIN14": 14, "WarehouseGLN": 13},
        "dates": _cols("SnapshotDate, BatchExpiryDate"),
        "ints": _cols("InboundShipmentLineNumber, DaysToExpiry, OpeningQuantityPacks, ReceivedQuantityPacks,"
                      "PutawayQuantityPacks, QuarantineQuantityPacks, AvailableQuantityPacks,"
                      "ReservedQuantityPacks, PickedQuantityPacks, ShippedQuantityPacks,"
                      "TransferInQuantityPacks, TransferOutQuantityPacks, DamagedQuantityPacks,"
                      "ExpiredQuantityPacks, AdjustmentQuantityPacks, ClosingQuantityPacks,"
                      "CycleCountVariancePacks, AllocatedBinCapacityPacks, WarehouseTotalCapacityPacks"),
        "nums": _cols("DockToStockHours, OrderPickingAccuracyPct"),
        "not_null": _cols("InventorySnapshotID, SnapshotDate, WarehouseLotID, InboundShipmentID,"
                          "InboundShipmentLineNumber, ProductionBatchID, MedicineID, WarehouseID,"
                          "StorageZoneID, BatchExpiryDate, ClosingQuantityPacks, AvailableQuantityPacks"),
        "non_negative": _cols("OpeningQuantityPacks, ReceivedQuantityPacks, PutawayQuantityPacks,"
                              "QuarantineQuantityPacks, AvailableQuantityPacks, ReservedQuantityPacks,"
                              "PickedQuantityPacks, ShippedQuantityPacks, TransferInQuantityPacks,"
                              "TransferOutQuantityPacks, DamagedQuantityPacks, ExpiredQuantityPacks,"
                              "ClosingQuantityPacks, AllocatedBinCapacityPacks"),
        "id_patterns": {"InventorySnapshotID": r"^INV-\d{9}$", "WarehouseLotID": r"^WHLOT-\d{7}$",
                        "InboundShipmentID": r"^MFG-SHP-\d{7}$", "ProductionBatchID": BATCH_ID,
                        "MedicineID": r"^MED\d{3}$", "WarehouseID": r"^WH\d{3}$"},
    },
}


def all_source_cols(spec):
    return spec["text"] + list(spec["codes"]) + spec["dates"] + spec["ints"] + spec["nums"]


def ddl_for(table, spec):
    """CREATE TABLE IF NOT EXISTS with explicit types and a primary key."""
    cols = []
    for c in spec["text"]:
        cols.append(f'"{c}" VARCHAR(120)')
    for c, n in spec["codes"].items():
        cols.append(f'"{c}" VARCHAR({n})')
    for c in spec["dates"]:
        cols.append(f'"{c}" DATE')
    for c in spec["ints"]:
        cols.append(f'"{c}" INTEGER')
    for c in spec["nums"]:
        cols.append(f'"{c}" NUMERIC(14,4)')
    cols += ['"SourceBatch" VARCHAR(20) NOT NULL', '"SourceFile" VARCHAR(120) NOT NULL',
             '"LoadRunID" VARCHAR(40) NOT NULL', '"LoadedAt" TIMESTAMP NOT NULL',
             '"RowHash" CHAR(32) NOT NULL']
    pk = ", ".join(f'"{c}"' for c in spec["pk"])
    body = ",\n    ".join(cols)
    return (f"CREATE TABLE IF NOT EXISTS public.{table} (\n    {body},\n    PRIMARY KEY ({pk})\n);\n"
            f'CREATE INDEX IF NOT EXISTS ix_{table}_sourcebatch ON public.{table} ("SourceBatch");')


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
    dag_id="dag_04_inv_ingestion",
    default_args=default_args,
    description="INV: FileSensor + checks + insert-only load of 02/03/04 into PostgreSQL staging",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,                 # waves must not load in parallel
    tags=["inv", "extract", "staging", "ingestion"],
)


# ══════════════════════════════════════════════
# Helpers
# ══════════════════════════════════════════════
def get_wave(**context):
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    wave = conf.get("batch_folder", Variable.get("current_batch", default_var="batch_1"))
    if wave not in WAVES:
        raise AirflowException(f"batch_folder must be one of {WAVES}, got {wave!r}")
    return wave


def wave_from_xcom(context):
    wave = context["ti"].xcom_pull(task_ids="run_source_checks", key="batch_folder")
    if wave not in WAVES:
        raise AirflowException(f"no valid batch_folder in XCom (got {wave!r})")
    return wave


def resolve_filepath(wave, stem):
    for ext in (".csv", ".xlsx"):
        p = os.path.join(INV_DIR, wave, stem + ext)
        if os.path.exists(p):
            return p
    return None


def read_source(path, spec):
    """Read with code columns as text so leading zeros survive."""
    str_cols = {c: str for c in list(spec["codes"]) + spec["text"]}
    if path.endswith(".xlsx"):
        return pd.read_excel(path, engine="openpyxl", dtype=str_cols)
    return pd.read_csv(path, low_memory=False, dtype=str_cols)


def append_metric_csv(name, rows):
    """Append rows to data/exports/<name>.csv (header only for a new file)."""
    if not rows:
        return
    os.makedirs(METRICS_DIR, exist_ok=True)
    path = os.path.join(METRICS_DIR, f"{name}.csv")
    df = pd.DataFrame(rows)
    df.to_csv(path, mode="a", header=not os.path.exists(path), index=False)


def log_phase1_metric(metric_type, data):
    """Same columns/order as dag_01 log_metric, so Phase 1's Grafana sync picks it up."""
    data = dict(data)
    data["MeasuredAt"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    data["RunDate"] = datetime.now().strftime("%Y-%m-%d")
    append_metric_csv(f"{metric_type}_metrics", [data])


def append_pg(df, table, engine):
    """Append-only insert into a metrics table (creates it on first use)."""
    if len(df):
        df.to_sql(table, engine, schema="public", if_exists="append", index=False)


class Checks:
    """Collects check results; ERROR failures raise at the end of the task."""

    def __init__(self, stage, wave, run_id):
        self.stage, self.wave, self.run_id, self.rows = stage, wave, run_id, []

    def add(self, table, name, failed, total=None, severity="ERROR", detail=""):
        failed = int(failed)
        status = "PASS" if failed == 0 else ("FAIL" if severity == "ERROR" else "WARN")
        self.rows.append({"RunID": self.run_id, "Stage": self.stage, "Wave": self.wave,
                          "TableName": table, "CheckName": name, "Severity": severity,
                          "Status": status, "FailedRows": failed,
                          "TotalRows": None if total is None else int(total),
                          "Detail": str(detail)[:500],
                          "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        tag = {"PASS": "  ok ", "FAIL": "FAIL ", "WARN": "warn "}[status]
        tot = "" if total is None else f" / {int(total):,}"
        print(f"[{tag}] {table:24s} {name:52s} {failed:>8,}{tot}{' | ' + str(detail) if detail else ''}")

    def finish(self, engine, csv_name="inv_staging_check_metrics"):
        df = pd.DataFrame(self.rows)
        append_metric_csv(csv_name, self.rows)
        try:
            append_pg(df, csv_name, engine)
        except Exception as e:                     # metrics must never hide the real result
            print(f"could not write {csv_name} to Postgres: {e}")
        fails = df[df.Status == "FAIL"] if len(df) else df
        n_warn = int((df.Status == "WARN").sum()) if len(df) else 0
        print(f"\n--- {self.stage} {self.wave}: {len(df) - len(fails) - n_warn} passed, "
              f"{n_warn} warnings, {len(fails)} errors ---")
        if len(fails):
            raise AirflowException(
                f"{len(fails)} ERROR checks failed in {self.stage} for {self.wave}:\n"
                + fails[["TableName", "CheckName", "FailedRows", "Detail"]].to_string(index=False))


def row_hash(df, cols):
    """MD5 of the standardised source values of each row (detects changed source rows)."""
    joined = df[cols].astype(str).agg("\x1f".join, axis=1)
    return joined.map(lambda s: hashlib.md5(s.encode("utf-8")).hexdigest())


# ══════════════════════════════════════════════
# Standardise + validate one file
# ══════════════════════════════════════════════
def parse_date_strict(series):
    """ISO, then DD/MM/YYYY (dayfirst). Never month-first. Bad -> NaT."""
    if pd.api.types.is_datetime64_any_dtype(series):
        return series
    s = series.astype("string").str.strip()
    out = pd.to_datetime(s, format="%Y-%m-%d", errors="coerce")
    out = out.fillna(pd.to_datetime(s, format="%d/%m/%Y", errors="coerce"))
    out = out.fillna(pd.to_datetime(s, format="%Y-%m-%d %H:%M:%S", errors="coerce"))
    return out


def standardise(df, spec):
    """Types only. Returns (df, problems{col: mask}) - values are never invented."""
    out = df.copy()
    problems = {}
    for c in spec["text"]:
        out[c] = out[c].astype("string").str.strip()
        out.loc[out[c] == "", c] = pd.NA
    for c, n in spec["codes"].items():
        s = out[c].astype("string").str.strip().str.replace(r"\.0$", "", regex=True)
        bad = s.notna() & ~s.str.fullmatch(r"\d{1,%d}" % n).fillna(False)
        problems[f"{c} is not a {n}-digit code"] = bad
        out[c] = s.str.zfill(n)
    for c in spec["dates"]:
        raw = out[c]
        d = parse_date_strict(raw)
        problems[f"{c} is not a valid date"] = raw.notna() & d.isna()
        problems[f"{c} outside 2020-2035"] = d.notna() & ((d < VALID_DATE_MIN) | (d > VALID_DATE_MAX))
        out[c] = d.dt.date
    for c in spec["ints"]:
        v = pd.to_numeric(out[c], errors="coerce")
        problems[f"{c} is not a whole number"] = (out[c].notna() & v.isna()) | (v.notna() & (v % 1 != 0))
        out[c] = v.round().astype("Int64")
    for c in spec["nums"]:
        v = pd.to_numeric(out[c], errors="coerce")
        problems[f"{c} is not a number"] = out[c].notna() & v.isna()
        out[c] = v
    return out, problems


def validate_and_split(raw, table, spec, wave, engine, checks):
    std, problems = standardise(raw, spec)
    for c in spec["not_null"]:
        problems[f"{c} is null"] = std[c].isna()
    for c in spec["non_negative"]:
        problems[f"{c} is negative"] = std[c].notna() & (std[c].astype(float) < 0)
    for c, pat in spec["id_patterns"].items():
        problems[f"{c} has wrong format"] = std[c].notna() & ~std[c].str.fullmatch(pat).fillna(False)

    reason = pd.Series("", index=std.index, dtype="object")
    for text_, mask in problems.items():
        mask = mask.fillna(False).astype(bool)
        if mask.any():                      # only rules that caught something are listed
            checks.add(table, f"row_rule: {text_}", mask.sum(), len(std), "WARN", "rows sent to rejected_rows")
        reason = reason.where(~mask, reason + text_ + "; ")
    checks.add(table, f"row_rules_checked ({len(problems)} rules)", 0, len(std), "INFO_OK")
    bad = reason != ""
    good = std[~bad].copy()

    if bad.any():
        rejected = pd.DataFrame({
            "TableName": table, "BatchFolder": wave,
            "Reason": reason[bad].str.rstrip("; ").to_numpy(),
            "RowData": raw[bad].astype(str).apply(lambda r: r.to_json(), axis=1).to_numpy(),
            "RejectedAt": datetime.now(),
        })
        rejected.to_sql("rejected_rows", engine, schema="public", if_exists="append", index=False)
        print(reason[bad].value_counts().head(10).to_string())

    log_phase1_metric("validation", {
        "TableName": table, "BatchFolder": wave, "RowsRead": len(raw),
        "RowsValid": len(good), "RowsRejected": int(bad.sum()),
        "RejectionRatePct": round(bad.sum() * 100 / max(len(raw), 1), 2),
    })
    return good, int(bad.sum())


# ══════════════════════════════════════════════
# Task 2: Step 1 checker on the source files
# ══════════════════════════════════════════════
def run_source_checks(**context):
    from inv_source_checks import InvSourceCheckError, run_checks

    wave = get_wave(**context)
    context["ti"].xcom_push(key="batch_folder", value=wave)
    try:
        rows = run_checks(INV_DIR, wave, fail_on_error=True, metrics_dir=METRICS_DIR)
        failed = None
    except InvSourceCheckError as e:
        rows, failed = None, e
    # copy this run's results into Postgres for Grafana (append only)
    path = os.path.join(METRICS_DIR, "inv_source_check_metrics.csv")
    if os.path.exists(path):
        allr = pd.read_csv(path, low_memory=False)
        last = allr[allr.Wave == wave].RunID.max()
        try:
            append_pg(allr[(allr.Wave == wave) & (allr.RunID == last)],
                      "inv_source_check_metrics", create_engine(STAGING_CONN))
        except Exception as e:
            print(f"could not write inv_source_check_metrics to Postgres: {e}")
    if failed:
        raise AirflowException(str(failed))
    print(f"Source checks passed for {wave}: {len(rows)} checks.")


# ══════════════════════════════════════════════
# Task 3: create tables if missing + wave order
# ══════════════════════════════════════════════
def prepare_staging(**context):
    wave = wave_from_xcom(context)
    engine = create_engine(STAGING_CONN)
    with engine.begin() as con:
        for table, spec in TABLES.items():
            con.execute(text(ddl_for(table, spec)))
            print(f"ready: public.{table}")

    checks = Checks("prepare_staging", wave, context["run_id"])
    earlier = WAVES[:WAVES.index(wave)]
    with engine.connect() as con:
        for table in TABLES:
            loaded = {r[0] for r in con.execute(text(f'SELECT DISTINCT "SourceBatch" FROM public.{table}'))}
            missing = [w for w in earlier if w not in loaded]
            checks.add(table, "earlier_waves_loaded_first", len(missing), len(earlier), "ERROR",
                       f"load {', '.join(missing)} before {wave}" if missing else f"loaded: {sorted(loaded)}")
            later = [w for w in WAVES[WAVES.index(wave) + 1:] if w in loaded]
            checks.add(table, "no_later_wave_loaded_yet", len(later), None, "WARN",
                       f"{later} already loaded; re-running an earlier wave" if later else "")
    checks.finish(engine)


# ══════════════════════════════════════════════
# Task 4: load one table
# ══════════════════════════════════════════════
def _insert_do_nothing(table, conn, keys, data_iter):
    rows = [dict(zip(keys, r)) for r in data_iter]
    stmt = pg_insert(table.table).values(rows).on_conflict_do_nothing()
    return conn.execute(stmt).rowcount


def load_table(table, **context):
    spec = TABLES[table]
    wave = wave_from_xcom(context)
    run_id = context["run_id"]
    engine = create_engine(STAGING_CONN)
    checks = Checks("load", wave, run_id)
    start = time.time()

    path = resolve_filepath(wave, spec["stem"])
    if path is None:
        raise AirflowException(f"{spec['stem']} not found in {INV_DIR}/{wave}")
    size_mb = os.path.getsize(path) / (1024 * 1024)
    raw = read_source(path, spec)
    print(f"Read {len(raw):,} rows from {path}")

    # columns
    src_cols = all_source_cols(spec)
    missing = [c for c in src_cols if c not in raw.columns]
    extra = [c for c in raw.columns if c not in src_cols]
    checks.add(table, "source_has_all_columns", len(missing), len(src_cols), "ERROR", ", ".join(missing))
    checks.add(table, "no_unexpected_columns", len(extra), None, "WARN", ", ".join(extra))
    if missing:
        checks.finish(engine)

    # row validation (bad rows -> rejected_rows)
    good, n_rej = validate_and_split(raw[src_cols], table, spec, wave, engine, checks)
    checks.add(table, "reconcile: read = valid + rejected", abs(len(raw) - len(good) - n_rej), len(raw))
    checks.add(table, "rejected_rows (see public.rejected_rows)", n_rej, len(raw),
               "ERROR" if n_rej > 0.01 * len(raw) else "WARN", "error above 1% of the file")

    pk = spec["pk"]
    checks.add(table, f"unique_in_file: {'+'.join(pk)}", good.duplicated(pk).sum(), len(good))

    # lineage
    if good.empty:
        checks.finish(engine)                                  # raises: nothing valid to load
    good["RowHash"] = row_hash(good, src_cols)
    good["SourceBatch"] = wave
    good["SourceFile"] = os.path.basename(path)
    good["LoadRunID"] = run_id[:40]
    good["LoadedAt"] = datetime.now()

    # what is already in staging?
    pk_sql = ", ".join(f'"{c}"' for c in pk)
    existing = pd.read_sql(f'SELECT {pk_sql}, "SourceBatch", "RowHash" FROM public.{table}', engine)
    for c in pk:
        if c in spec["ints"]:
            existing[c] = existing[c].astype("Int64")
    m = good[pk + ["RowHash"]].merge(existing, on=pk, how="left", suffixes=("", "_db"))
    other_wave = m.SourceBatch.notna() & (m.SourceBatch != wave)
    same_wave = m.SourceBatch == wave
    changed = same_wave & (m.RowHash != m.RowHash_db)
    checks.add(table, "no_id_collision_with_other_wave", other_wave.sum(), len(good), "ERROR",
               ", ".join(sorted(m.SourceBatch[other_wave].dropna().unique())))
    checks.add(table, "already_loaded_rows_unchanged", changed.sum(), int(same_wave.sum()), "ERROR",
               "source changed since it was loaded; staging is insert-only")
    if other_wave.any() or changed.any() or good.duplicated(pk).any():
        checks.finish(engine)                                  # raises

    new_rows = good[m.SourceBatch.isna().to_numpy()]
    print(f"{len(new_rows):,} new rows, {int(same_wave.sum()):,} already loaded for {wave} (skipped)")

    inserted = 0
    if len(new_rows):
        cols = src_cols + LINEAGE_COLS
        with engine.begin() as con:                            # all or nothing
            res = new_rows[cols].astype(object).where(new_rows[cols].notna(), None).to_sql(
                table, con, schema="public", if_exists="append", index=False,
                chunksize=5000, method=_insert_do_nothing)
            inserted = int(res) if res is not None else len(new_rows)
    checks.add(table, "inserted = new rows", abs(inserted - len(new_rows)), len(new_rows))
    if inserted:
        # refresh planner statistics now (changes no data), so the checks below
        # and in post_load_checks get good query plans straight away
        with engine.begin() as con:
            con.execute(text(f"ANALYZE public.{table}"))

    # after load: staging vs file
    db_cnt = pd.read_sql(text(f'SELECT COUNT(*) AS n FROM public.{table} WHERE "SourceBatch" = :w'),
                         engine, params={"w": wave}).n[0]
    checks.add(table, "staging rows for wave = valid rows in file", abs(int(db_cnt) - len(good)), len(good),
               "ERROR", f"staging {int(db_cnt):,} vs file {len(good):,}")

    measure_cols = [c for c in spec["ints"] + spec["nums"] if c not in pk]
    sums_sql = ", ".join(f'COALESCE(SUM("{c}"),0) AS "{c}"' for c in measure_cols)
    db_sums = pd.read_sql(text(f'SELECT {sums_sql} FROM public.{table} WHERE "SourceBatch" = :w'),
                          engine, params={"w": wave}).iloc[0]
    bad_sums = []
    for c in measure_cols:
        f_sum = float(pd.to_numeric(good[c], errors="coerce").fillna(0).sum())
        d_sum = float(db_sums[c])
        if abs(f_sum - d_sum) > max(0.01, 1e-6 * abs(f_sum)):
            bad_sums.append(f"{c}: file {f_sum:,.2f} vs staging {d_sum:,.2f}")
    checks.add(table, "column sums staging = file", len(bad_sums), len(measure_cols), "ERROR", "; ".join(bad_sums))

    nn_sql = " + ".join(f'SUM(CASE WHEN "{c}" IS NULL THEN 1 ELSE 0 END)' for c in spec["not_null"])
    n_null = pd.read_sql(text(f'SELECT COALESCE({nn_sql},0) AS n FROM public.{table} WHERE "SourceBatch" = :w'),
                         engine, params={"w": wave}).n[0]
    checks.add(table, "key columns not null in staging", int(n_null), int(db_cnt))

    elapsed = time.time() - start
    recon = {"RunID": run_id, "Wave": wave, "TableName": table, "SourceFile": os.path.basename(path),
             "RowsRead": len(raw), "RowsValid": len(good), "RowsRejected": n_rej,
             "RowsAlreadyLoaded": int(same_wave.sum()), "RowsInserted": inserted,
             "StagingRowsForWave": int(db_cnt), "LoadTimeSec": round(elapsed, 2),
             "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
    append_metric_csv("inv_load_reconciliation", [recon])      # CSV keeps its original columns
    # Postgres also gets the source file size (for Grafana's Size (MB) / Total Data Ingested).
    # The column is added in place if missing; no data is dropped or rewritten.
    recon_pg = {**recon, "FileSizeMB": round(size_mb, 2)}
    with engine.begin() as con:
        if con.execute(text("SELECT to_regclass('public.inv_load_reconciliation')")).scalar():
            con.execute(text('ALTER TABLE public.inv_load_reconciliation '
                             'ADD COLUMN IF NOT EXISTS "FileSizeMB" DOUBLE PRECISION'))
    append_pg(pd.DataFrame([recon_pg]), "inv_load_reconciliation", engine)
    log_phase1_metric("ingestion", {
        "TableName": table, "SourceFile": os.path.basename(path), "BatchFolder": wave,
        "RowsLoaded": inserted, "LoadTimeSec": round(elapsed, 2), "FileSizeMB": round(size_mb, 2),
        "ThroughputRowsPerSec": round(inserted / max(elapsed, 0.01), 0),
        "Status": "SUCCESS" if inserted else "SKIPPED_ALREADY_LOADED",
    })
    print(f"{table}: inserted {inserted:,}, staging rows for {wave} = {int(db_cnt):,}, {elapsed:.1f}s")
    checks.finish(engine)


# ══════════════════════════════════════════════
# Task 5: cross-table checks inside staging
# ══════════════════════════════════════════════
def post_load_checks(**context):
    wave = wave_from_xcom(context)
    engine = create_engine(STAGING_CONN)
    checks = Checks("post_load", wave, context["run_id"])

    def q(sql, **p):
        return int(pd.read_sql(text(sql), engine, params=p).iloc[0, 0] or 0)

    w = {"w": wave}
    n02 = q('SELECT COUNT(*) FROM inv_manufacturing WHERE "SourceBatch"=:w', **w)
    n03 = q('SELECT COUNT(*) FROM inv_deliveries WHERE "SourceBatch"=:w', **w)
    n04 = q('SELECT COUNT(*) FROM inv_warehouse_snapshot WHERE "SourceBatch"=:w', **w)
    for t, n in (("inv_manufacturing", n02), ("inv_deliveries", n03), ("inv_warehouse_snapshot", n04)):
        checks.add(t, "wave has rows in staging", 1 if n == 0 else 0, None, "ERROR", f"{n:,} rows")

    # referential integrity (cumulative: earlier waves count as valid targets)
    checks.add("inv_deliveries", "FK ProductionBatchID -> inv_manufacturing", q('''
        SELECT COUNT(*) FROM inv_deliveries d LEFT JOIN inv_manufacturing m USING ("ProductionBatchID")
        WHERE d."SourceBatch"=:w AND m."ProductionBatchID" IS NULL''', **w), n03)
    checks.add("inv_warehouse_snapshot", "FK ProductionBatchID -> inv_manufacturing", q('''
        SELECT COUNT(*) FROM inv_warehouse_snapshot s LEFT JOIN inv_manufacturing m USING ("ProductionBatchID")
        WHERE s."SourceBatch"=:w AND m."ProductionBatchID" IS NULL''', **w), n04)
    checks.add("inv_warehouse_snapshot", "FK InboundShipmentID+Line -> inv_deliveries", q('''
        SELECT COUNT(*) FROM inv_warehouse_snapshot s LEFT JOIN inv_deliveries d
          ON d."ShipmentID"=s."InboundShipmentID" AND d."ShipmentLineNumber"=s."InboundShipmentLineNumber"
        WHERE s."SourceBatch"=:w AND d."ShipmentID" IS NULL''', **w), n04)

    has_master = q("SELECT COUNT(*) FROM information_schema.tables "
                   "WHERE table_schema='public' AND table_name='master_data'")
    if has_master:
        for t, n in (("inv_manufacturing", n02), ("inv_deliveries", n03), ("inv_warehouse_snapshot", n04)):
            checks.add(t, "FK MedicineID -> master_data (Phase 1 staging)", q(f'''
                SELECT COUNT(*) FROM {t} x WHERE x."SourceBatch"=:w AND NOT EXISTS
                (SELECT 1 FROM master_data md WHERE md."MedicineID" = x."MedicineID")''', **w), n)
    else:
        checks.add("master_data", "Phase 1 master_data exists in staging", 1, None, "WARN",
                   "run dag_01 first; medicine FK not checked")

    # consistency between files (what build_inv_sources fixed)
    checks.add("inv_deliveries", "medicine = batch medicine", q('''
        SELECT COUNT(*) FROM inv_deliveries d JOIN inv_manufacturing m USING ("ProductionBatchID")
        WHERE d."SourceBatch"=:w AND d."MedicineID" <> m."MedicineID"''', **w), n03)
    checks.add("inv_deliveries", "dispatched on/after batch release", q('''
        SELECT COUNT(*) FROM inv_deliveries d JOIN inv_manufacturing m USING ("ProductionBatchID")
        WHERE d."SourceBatch"=:w AND d."DispatchDate" < m."BatchReleaseDate"''', **w), n03)
    checks.add("inv_warehouse_snapshot", "medicine = batch medicine", q('''
        SELECT COUNT(*) FROM inv_warehouse_snapshot s JOIN inv_manufacturing m USING ("ProductionBatchID")
        WHERE s."SourceBatch"=:w AND s."MedicineID" <> m."MedicineID"''', **w), n04)
    checks.add("inv_warehouse_snapshot", "BatchExpiryDate = batch ExpiryDate", q('''
        SELECT COUNT(*) FROM inv_warehouse_snapshot s JOIN inv_manufacturing m USING ("ProductionBatchID")
        WHERE s."SourceBatch"=:w AND s."BatchExpiryDate" <> m."ExpiryDate"''', **w), n04)
    checks.add("inv_warehouse_snapshot", "warehouse = shipment destination", q('''
        SELECT COUNT(*) FROM inv_warehouse_snapshot s JOIN inv_deliveries d
          ON d."ShipmentID"=s."InboundShipmentID" AND d."ShipmentLineNumber"=s."InboundShipmentLineNumber"
        WHERE s."SourceBatch"=:w AND s."WarehouseID" <> d."DestinationWarehouseID"''', **w), n04)
    checks.add("inv_warehouse_snapshot", "batch = shipment batch", q('''
        SELECT COUNT(*) FROM inv_warehouse_snapshot s JOIN inv_deliveries d
          ON d."ShipmentID"=s."InboundShipmentID" AND d."ShipmentLineNumber"=s."InboundShipmentLineNumber"
        WHERE s."SourceBatch"=:w AND s."ProductionBatchID" <> d."ProductionBatchID"''', **w), n04)
    checks.add("inv_warehouse_snapshot", "snapshot on/after delivery", q('''
        SELECT COUNT(*) FROM inv_warehouse_snapshot s JOIN inv_deliveries d
          ON d."ShipmentID"=s."InboundShipmentID" AND d."ShipmentLineNumber"=s."InboundShipmentLineNumber"
        WHERE s."SourceBatch"=:w AND s."SnapshotDate" < d."ActualDeliveryDate"''', **w), n04)
    checks.add("inv_warehouse_snapshot", "one batch per lot (all waves)", q('''
        SELECT COUNT(*) FROM (SELECT "WarehouseLotID" FROM inv_warehouse_snapshot
        GROUP BY 1 HAVING COUNT(DISTINCT "ProductionBatchID") > 1) x'''), None)
    checks.add("inv_warehouse_snapshot", "one warehouse per lot (all waves)", q('''
        SELECT COUNT(*) FROM (SELECT "WarehouseLotID" FROM inv_warehouse_snapshot
        GROUP BY 1 HAVING COUNT(DISTINCT "WarehouseID") > 1) x'''), None)
    checks.add("inv_warehouse_snapshot", "same lot twice on one day", q('''
        SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM inv_warehouse_snapshot
        WHERE "SourceBatch"=:w GROUP BY "WarehouseLotID", "SnapshotDate" HAVING COUNT(*) > 1) x''', **w),
        n04, "WARN", "known generator quirk; fact key is InventorySnapshotID")

    # date windows per wave
    lo, hi = WAVE_WINDOWS[wave]
    checks.add("inv_warehouse_snapshot", f"SnapshotDate within {lo}..{hi}", q('''
        SELECT COUNT(*) FROM inv_warehouse_snapshot WHERE "SourceBatch"=:w
        AND ("SnapshotDate" < CAST(:lo AS DATE) OR "SnapshotDate" > CAST(:hi AS DATE))''', lo=lo, hi=hi, **w), n04)
    checks.add("inv_deliveries", f"DispatchDate within {lo}..{hi}", q('''
        SELECT COUNT(*) FROM inv_deliveries WHERE "SourceBatch"=:w
        AND ("DispatchDate" < CAST(:lo AS DATE) OR "DispatchDate" > CAST(:hi AS DATE))''', lo=lo, hi=hi, **w), n03)
    checks.add("inv_warehouse_snapshot", "no snapshot date shared with another wave", q('''
        SELECT COUNT(*) FROM (
          SELECT "SnapshotDate" FROM inv_warehouse_snapshot WHERE "SourceBatch"=:w
          INTERSECT
          SELECT "SnapshotDate" FROM inv_warehouse_snapshot WHERE "SourceBatch"<>:w) x''', **w), None)
    # (set-based on purpose: the old correlated EXISTS could run for many minutes
    #  when Postgres had no fresh statistics right after a big insert)

    # staging vs files, per wave (all waves loaded so far)
    for table, spec in TABLES.items():
        for wv in WAVES[:WAVES.index(wave) + 1]:
            p = resolve_filepath(wv, spec["stem"])
            if p is None:
                continue
            n_file = len(read_source(p, spec))
            n_db = q(f'SELECT COUNT(*) FROM {table} WHERE "SourceBatch"=:x', x=wv)
            n_rej = q("SELECT COUNT(*) FROM information_schema.tables WHERE table_name='rejected_rows'")
            if n_rej:
                n_rej = q('SELECT COUNT(*) FROM rejected_rows WHERE "TableName"=:t AND "BatchFolder"=:x',
                          t=table, x=wv)
            checks.add(table, f"{wv}: staging + rejected >= file rows", max(0, n_file - n_db - n_rej), n_file,
                       "ERROR", f"file {n_file:,}, staging {n_db:,}, rejected {n_rej:,}")

    checks.finish(engine)


# ══════════════════════════════════════════════
# Task 6: storage metrics (same format as dag_01)
# ══════════════════════════════════════════════
def prepare_inv_folder(**context):
    """Step 5: make sure data/inv/<wave> exists (the fixer never overwrites)."""
    from build_inv_sources import build_wave

    wave = get_wave(**context)
    out = os.path.join(INV_DIR, wave)
    if os.path.isdir(out):
        print(f"{out} already exists: used as it is (never rebuilt or overwritten).")
        return
    print(f"{out} does not exist yet: building it from data/{wave} with the Step 1 fixer ...")
    t0 = time.time()
    # source checks run in the next tasks (run_source_checks), so not twice here
    summary = build_wave(DATA_DIR, wave, run_source_checks=False)
    print(f"built {out} in {time.time() - t0:.0f}s: {summary}")
    if not os.path.isdir(out):
        raise AirflowException(f"{out} was not created")


def trigger_dag_05(**context):
    """Step 5: hand over to dag_05 (chain runs only, run_inv on)."""
    from inv_chain import trigger_next
    trigger_next(context, "dag_05_inv_transform", wave_from_xcom(context))


def storage_metrics(**context):
    wave = wave_from_xcom(context)
    engine = create_engine(STAGING_CONN)
    for t in TABLES:
        cnt = int(pd.read_sql(f"SELECT COUNT(*) AS n FROM public.{t}", engine).n[0])
        size = float(pd.read_sql(f"SELECT pg_total_relation_size('public.{t}') AS b", engine).b[0])
        print(f"  {t:25s} | {cnt:>10,} rows | {size / 1048576:>8.2f} MB")
        log_phase1_metric("storage", {"Layer": "Staging (PostgreSQL)", "TableName": t, "RowCount": cnt,
                                      "SizeMB": round(size / 1048576, 2), "BatchFolder": wave})


# ══════════════════════════════════════════════
# Task definitions
# ══════════════════════════════════════════════
t_prepare_folder = PythonOperator(task_id="prepare_inv_folder", python_callable=prepare_inv_folder, dag=dag)
t_sensor = FileSensor(
    task_id="wait_for_inv_files",
    filepath="/opt/airflow/data/inv/{{ dag_run.conf.get('batch_folder', 'batch_1') }}/04_warehouse_data.*",
    fs_conn_id="fs_default",
    poke_interval=10,
    timeout=300,
    mode="poke",
    dag=dag,
)
t_source_checks = PythonOperator(task_id="run_source_checks", python_callable=run_source_checks, dag=dag)
t_prepare = PythonOperator(task_id="prepare_staging", python_callable=prepare_staging, dag=dag)
t_loads = [
    PythonOperator(task_id=f"load_{t}", python_callable=load_table, op_kwargs={"table": t}, dag=dag)
    for t in TABLES
]
t_post = PythonOperator(task_id="post_load_checks", python_callable=post_load_checks, dag=dag)
t_storage = PythonOperator(task_id="storage_metrics", python_callable=storage_metrics, dag=dag)
t_next = PythonOperator(task_id="trigger_dag_05", python_callable=trigger_dag_05, retries=0, dag=dag)

#                                                    ┌─► load_inv_manufacturing ──────┐
#  sensor → run_source_checks → prepare_staging ─────┼─► load_inv_deliveries ─────────┼─► post_load_checks → storage_metrics
#                                                    └─► load_inv_warehouse_snapshot ─┘
#  (step 5: prepare_inv_folder first, trigger_dag_05 last)
t_prepare_folder >> t_sensor >> t_source_checks >> t_prepare >> t_loads >> t_post >> t_storage >> t_next
