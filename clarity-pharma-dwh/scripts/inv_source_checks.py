"""
Phase 2 (INV) - Step 1: source file checks for 02 / 03 / 04
============================================================
Checks the three inventory source files for one wave (baseline, batch_1 or
batch_2) BEFORE anything is loaded into staging.

Files checked (same names dag_00 already writes, .xlsx first then .csv):
  02_manufacturing_data          -> DimProductionBatch
  03_manufacturer_delivery_data  -> FactReplenishment, DimCarrier, DimWarehouse
  04_warehouse_data              -> FactInventorySnapshot, DimWarehouse, DimStorageZone
  01_master_data                 -> only read, to check MedicineID exists

This file only READS. It never writes to Postgres or DuckDB, never deletes or
overwrites anything. The only thing it writes is one new append-only CSV:
  /opt/airflow/data/exports/inv_source_check_metrics.csv
(same folder and same append pattern as Phase 1 log_metric()).

Severity:
  ERROR -> the wave must not be loaded. run_checks(..., fail_on_error=True)
           raises InvSourceCheckError after logging every result.
  WARN  -> known generator quirk or soft rule. Logged with counts, load goes on.
           dag_05 fixes these (recompute / clamp / log), it never drops rows.
  INFO  -> a figure kept for the report (row counts, ranges).

Use from a DAG later (dag_04, first task):
    from inv_source_checks import run_checks
    run_checks(DATA_DIR, batch_folder, fail_on_error=True)

Use by hand:
    python inv_source_checks.py /opt/airflow/data batch_1
    python inv_source_checks.py /opt/airflow/data all
"""

import os
import sys
from datetime import datetime

import numpy as np
import pandas as pd

# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────
DEFAULT_DATA_DIR = "/opt/airflow/data"
METRICS_FILE_NAME = "inv_source_check_metrics.csv"
WAVES = ["baseline", "batch_1", "batch_2"]

# Expected row counts per wave (baseline = source dataset, batches = dag_00 config)
EXPECTED_ROWS = {
    "baseline": {"02": 561, "03": 999, "04": 112184},
    "batch_1": {"02": 120, "03": 220, "04": 24000},
    "batch_2": {"02": 120, "03": 220, "04": 24000},
}

# Date window each wave's event dates must fall in.
# Baseline snapshots end 31/12/2025, but late-2025 batches are dispatched up to
# 26/01/2026 in the source file, so the baseline window runs to 31/01/2026.
WAVE_WINDOWS = {
    "baseline": ("2023-01-01", "2026-01-31"),
    "batch_1": ("2026-01-01", "2026-06-30"),
    "batch_2": ("2026-07-01", "2026-12-31"),
}
SANE_DATE_MIN = pd.Timestamp("2020-01-01")
SANE_DATE_MAX = pd.Timestamp("2035-12-31")

NEAR_EXPIRY_DAYS = 180          # the source rule (baseline). Generator uses 90.
BALANCE_WARN_PCT = 2.0          # baseline is about 0.8 %
BALANCE_ERROR_PCT = 5.0

KNOWN_WAREHOUSES = {"WH001", "WH002", "WH003", "WH004", "WH005", "WH006"}
FLAG_VALUES = {"Y", "N", "1", "0", "1.0", "0.0", "TRUE", "FALSE"}

REQUIRED_COLUMNS = {
    "02": [
        "ManufacturingOrderID", "ProductionBatchID", "MedicineID", "PlantID",
        "OrderDate", "ActualCompletionDate", "BatchReleaseDate", "ExpiryDate",
        "DemandSignalSource", "PlanningRunType", "ManufacturingPriority",
        "BatchStatus", "QualityTestStatus", "DeviationFlag", "DeviationCategory",
        "DelayDays", "DelayReason", "YieldPct", "ReleasedQuantityPacks",
        "CostPerReleasedPackUSD",
    ],
    "03": [
        "ShipmentID", "ShipmentLineNumber", "SSCC18", "ManufacturingOrderID",
        "ProductionBatchID", "MedicineID", "OriginPlantID", "OriginPlantGLN",
        "OriginPlantName", "DestinationWarehouseID", "DestinationCity",
        "DestinationState", "DestinationCountryCode", "CarrierID", "CarrierName",
        "TransportMode", "ColdChainRequiredFlag", "DispatchDate",
        "PromisedDeliveryDate", "ActualDeliveryDate", "ShippedQuantityPacks",
        "ReceivedQuantityPacks", "DamagedQuantityPacks", "ShortQuantityPacks",
        "DistanceMiles", "TransitHours", "OnTimeDeliveryFlag",
        "InFullDeliveryFlag", "OTIFFlag", "FreightCostUSD",
        "FreightCostPerPackUSD", "SealNumber",
        "TemperatureMonitoringRequiredFlag", "TemperatureExcursionFlag",
        "DeliveryExceptionReason",
    ],
    "04": [
        "InventorySnapshotID", "SnapshotDate", "WarehouseLotID",
        "InboundShipmentID", "InboundShipmentLineNumber", "ProductionBatchID",
        "MedicineID", "WarehouseID", "WarehouseGLN", "WarehouseName",
        "StorageZoneID", "StorageCondition", "BatchExpiryDate", "DaysToExpiry",
        "InventoryStatus", "OpeningQuantityPacks", "ReceivedQuantityPacks",
        "PutawayQuantityPacks", "QuarantineQuantityPacks",
        "AvailableQuantityPacks", "ReservedQuantityPacks", "PickedQuantityPacks",
        "ShippedQuantityPacks", "TransferInQuantityPacks",
        "TransferOutQuantityPacks", "DamagedQuantityPacks",
        "ExpiredQuantityPacks", "AdjustmentQuantityPacks", "ClosingQuantityPacks",
        "StockoutFlag", "NearExpiryFlag", "FEFOComplianceFlag",
        "CycleCountPerformedFlag", "CycleCountVariancePacks", "DockToStockHours",
        "OrderPickingAccuracyPct", "AllocatedBinCapacityPacks",
        "WarehouseTotalCapacityPacks", "WarehouseActivityStatus",
    ],
}

FILE_STEMS = {
    "01": "01_master_data",
    "02": "02_manufacturing_data",
    "03": "03_manufacturer_delivery_data",
    "04": "04_warehouse_data",
}


class InvSourceCheckError(Exception):
    """Raised when at least one ERROR check fails for a wave."""


# ──────────────────────────────────────────────
# Reading helpers (same .xlsx-then-.csv rule as Phase 1 dag_01)
# ──────────────────────────────────────────────
def resolve_filepath(data_dir, folder, stem):
    for ext in (".xlsx", ".csv"):
        p = os.path.join(data_dir, folder, stem + ext)
        if os.path.exists(p):
            return p
    return None


def smart_read(path):
    if path.endswith(".xlsx"):
        return pd.read_excel(path, engine="openpyxl")
    return pd.read_csv(path, low_memory=False)


def parse_dates(series):
    """
    Parse a date column that may be YYYY-MM-DD (baseline, generated 03/04),
    DD/MM/YYYY (generated 02) or already a datetime (Excel cell).
    Returns (parsed_series, n_unparseable). Never guesses month-first.
    """
    if pd.api.types.is_datetime64_any_dtype(series):
        return series, 0
    s = series.astype("string").str.strip()
    iso = pd.to_datetime(s, format="%Y-%m-%d", errors="coerce")
    dmy = pd.to_datetime(s, format="%d/%m/%Y", errors="coerce")
    # Excel may hand back 'YYYY-MM-DD 00:00:00'
    iso_ts = pd.to_datetime(s, format="%Y-%m-%d %H:%M:%S", errors="coerce")
    out = iso.fillna(dmy).fillna(iso_ts)
    bad = int((out.isna() & s.notna()).sum())
    return out, bad


def norm_flag(series):
    """Y/N, 1/0, True/False -> 1/0 (NaN stays NaN)."""
    s = series.astype("string").str.strip().str.upper()
    return s.map({"Y": 1, "1": 1, "1.0": 1, "TRUE": 1,
                  "N": 0, "0": 0, "0.0": 0, "FALSE": 0}).astype("Float64")


def prior_waves(folder):
    """Waves loaded before this one (for cumulative FK and ID-collision checks)."""
    return WAVES[:WAVES.index(folder)] if folder in WAVES else []


# ──────────────────────────────────────────────
# Result collector
# ──────────────────────────────────────────────
class CheckLog:
    def __init__(self, wave):
        self.wave = wave
        self.rows = []

    def add(self, file_key, check, severity, failed, total, detail=""):
        failed = int(failed)
        total = int(total)
        status = "PASS" if failed == 0 else ("FAIL" if severity == "ERROR" else severity)
        if severity == "INFO":
            status = "INFO"
        self.rows.append({
            "Wave": self.wave,
            "SourceFile": FILE_STEMS.get(file_key, file_key),
            "CheckName": check,
            "Severity": severity,
            "Status": status,
            "FailedRows": failed,
            "TotalRows": total,
            "FailedPct": round(100.0 * failed / total, 3) if total else 0.0,
            "Detail": str(detail)[:500],
        })
        tag = {"PASS": "  ok ", "FAIL": "FAIL ", "WARN": "warn ", "INFO": "info "}[status]
        extra = f" | {detail}" if detail else ""
        print(f"[{tag}] {self.wave:9s} {FILE_STEMS.get(file_key, file_key):31s} "
              f"{check:45s} {failed:>7,} / {total:,}{extra}")

    def check(self, file_key, name, mask_or_count, total, severity="ERROR", detail=""):
        failed = int(mask_or_count.sum()) if hasattr(mask_or_count, "sum") else int(mask_or_count)
        self.add(file_key, name, severity, failed, total, detail)

    def errors(self):
        return [r for r in self.rows if r["Status"] == "FAIL"]


# ──────────────────────────────────────────────
# Main entry point
# ──────────────────────────────────────────────
def run_checks(data_dir=DEFAULT_DATA_DIR, folder="baseline", fail_on_error=True,
               metrics_dir=None, write_metrics=True):
    """
    Run every check for one wave. Returns the list of result dicts.
    Raises InvSourceCheckError at the end if any ERROR failed and fail_on_error.
    """
    log = CheckLog(folder)
    run_id = datetime.now().strftime("%Y%m%d%H%M%S")
    print(f"\n=== INV source checks: {folder} ({data_dir}) ===")

    # ── 1. Files exist + read ───────────────────────────────
    frames, paths = {}, {}
    for key in ("01", "02", "03", "04"):
        p = resolve_filepath(data_dir, folder, FILE_STEMS[key])
        paths[key] = p
        log.check(key, "file_exists", 0 if p else 1, 1, "ERROR",
                  p or f"missing {FILE_STEMS[key]}.xlsx/.csv in {folder}")
        if p:
            frames[key] = smart_read(p)

    if any(k not in frames for k in ("02", "03", "04")):
        return _finish(log, run_id, data_dir, metrics_dir, write_metrics, fail_on_error)

    d2, d3, d4 = frames["02"].copy(), frames["03"].copy(), frames["04"].copy()

    # ── 2. Required columns ─────────────────────────────────
    missing_any = False
    for key, df in (("02", d2), ("03", d3), ("04", d4)):
        missing = [c for c in REQUIRED_COLUMNS[key] if c not in df.columns]
        missing_any |= bool(missing)
        log.check(key, "required_columns", len(missing), len(REQUIRED_COLUMNS[key]),
                  "ERROR", ", ".join(missing))
    if missing_any:
        return _finish(log, run_id, data_dir, metrics_dir, write_metrics, fail_on_error)

    # ── 3. Row counts ───────────────────────────────────────
    for key, df in (("02", d2), ("03", d3), ("04", d4)):
        exp = EXPECTED_ROWS.get(folder, {}).get(key)
        log.check(key, "row_count_not_zero", 1 if len(df) == 0 else 0, 1, "ERROR")
        if exp is not None:
            log.check(key, "row_count_matches_expected", abs(len(df) - exp), exp, "WARN",
                      f"got {len(df):,}, expected {exp:,}")

    # ── 4. Key columns not null ─────────────────────────────
    not_null = {
        "02": ["ProductionBatchID", "ManufacturingOrderID", "MedicineID", "PlantID",
               "BatchReleaseDate", "ExpiryDate"],
        "03": ["ShipmentID", "ShipmentLineNumber", "ProductionBatchID", "MedicineID",
               "DestinationWarehouseID", "CarrierID", "DispatchDate",
               "PromisedDeliveryDate", "ActualDeliveryDate"],
        "04": ["InventorySnapshotID", "SnapshotDate", "WarehouseLotID",
               "InboundShipmentID", "ProductionBatchID", "MedicineID", "WarehouseID",
               "StorageZoneID", "BatchExpiryDate", "ClosingQuantityPacks",
               "AvailableQuantityPacks"],
    }
    for key, df in (("02", d2), ("03", d3), ("04", d4)):
        for c in not_null[key]:
            log.check(key, f"not_null:{c}", df[c].isna(), len(df), "ERROR")

    # ── 5. Duplicate keys ───────────────────────────────────
    log.check("02", "unique:ProductionBatchID", d2.duplicated("ProductionBatchID"), len(d2))
    log.check("02", "unique:ManufacturingOrderID", d2.duplicated("ManufacturingOrderID"), len(d2))
    log.check("03", "unique:ShipmentID+LineNumber",
              d3.duplicated(["ShipmentID", "ShipmentLineNumber"]), len(d3))
    log.check("04", "unique:InventorySnapshotID", d4.duplicated("InventorySnapshotID"), len(d4))
    log.check("04", "no_full_duplicate_rows", d4.duplicated(), len(d4))
    # Grain of 04 is one row per lot per day. The fixer splits any extra row of
    # a lot-day into its own lot (build_inv_sources.split_dup_lot_days), and
    # repair_dup_lot_days.py does the same for data built before that fix.
    log.check("04", "unique:WarehouseLotID+SnapshotDate",
              d4.duplicated(["WarehouseLotID", "SnapshotDate"]), len(d4), "ERROR",
              "same lot twice on one day: run repair_dup_lot_days.py")

    # ── 6. Dates parse + sane + inside wave window ──────────
    date_cols = {
        "02": ["OrderDate", "ActualCompletionDate", "BatchReleaseDate", "ExpiryDate"],
        "03": ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"],
        "04": ["SnapshotDate", "BatchExpiryDate"],
    }
    for key, df in (("02", d2), ("03", d3), ("04", d4)):
        for c in date_cols[key]:
            parsed, bad = parse_dates(df[c])
            df[c] = parsed
            log.check(key, f"date_parses:{c}", bad, len(df), "ERROR")
            out = parsed.notna() & ((parsed < SANE_DATE_MIN) | (parsed > SANE_DATE_MAX))
            log.check(key, f"date_in_2020_2035:{c}", out, len(df), "ERROR")

    lo, hi = (pd.Timestamp(x) for x in WAVE_WINDOWS.get(folder, ("2000-01-01", "2100-01-01")))
    log.check("04", "SnapshotDate_in_wave_window",
              (d4.SnapshotDate < lo) | (d4.SnapshotDate > hi), len(d4), "ERROR",
              f"{lo.date()} to {hi.date()}")
    log.check("03", "DispatchDate_in_wave_window",
              (d3.DispatchDate < lo) | (d3.DispatchDate > hi), len(d3), "ERROR",
              f"{lo.date()} to {hi.date()}")
    log.check("02", "OrderDate_in_wave_window",
              (d2.OrderDate < lo) | (d2.OrderDate > hi), len(d2), "WARN",
              f"{lo.date()} to {hi.date()}")
    log.add("04", "info:SnapshotDate_range", "INFO", 0, len(d4),
            f"{d4.SnapshotDate.min().date()} to {d4.SnapshotDate.max().date()}, "
            f"{d4.SnapshotDate.nunique():,} days")
    log.add("04", "info:BatchExpiryDate_max", "INFO", 0, len(d4),
            f"latest expiry {d4.BatchExpiryDate.max().date()} (DimDate coverage is handled by the re-key)")

    # ── 7. Date order rules ─────────────────────────────────
    log.check("02", "release_after_completion",
              d2.BatchReleaseDate < d2.ActualCompletionDate, len(d2), "ERROR")
    log.check("02", "expiry_after_release", d2.ExpiryDate <= d2.BatchReleaseDate, len(d2), "ERROR")
    log.check("03", "promised_on_or_after_dispatch",
              d3.PromisedDeliveryDate < d3.DispatchDate, len(d3), "ERROR")
    log.check("03", "delivered_on_or_after_dispatch",
              d3.ActualDeliveryDate < d3.DispatchDate, len(d3), "ERROR")
    log.check("04", "DaysToExpiry_equals_expiry_minus_snapshot",
              (d4.BatchExpiryDate - d4.SnapshotDate).dt.days != pd.to_numeric(d4.DaysToExpiry, errors="coerce"),
              len(d4), "WARN", "dag_05 recomputes it from the dates")

    # ── 8. Flags have allowed values ────────────────────────
    flag_cols = {
        "02": ["DeviationFlag"],
        "03": ["ColdChainRequiredFlag", "OnTimeDeliveryFlag", "InFullDeliveryFlag", "OTIFFlag",
               "TemperatureMonitoringRequiredFlag", "TemperatureExcursionFlag"],
        "04": ["StockoutFlag", "NearExpiryFlag", "FEFOComplianceFlag", "CycleCountPerformedFlag"],
    }
    for key, df in (("02", d2), ("03", d3), ("04", d4)):
        for c in flag_cols[key]:
            vals = df[c].astype("string").str.strip().str.upper()
            bad = vals.notna() & ~vals.isin(FLAG_VALUES)
            log.check(key, f"flag_values:{c}", bad, len(df), "ERROR",
                      "values: " + ", ".join(sorted(vals.dropna().unique())[:6]))
            df[c + "_n"] = norm_flag(df[c])

    # Flag logic vs the source rules
    days_left = (d4.BatchExpiryDate - d4.SnapshotDate).dt.days
    rule_near = (days_left <= NEAR_EXPIRY_DAYS).astype(int)
    log.check("04", f"NearExpiryFlag_matches_{NEAR_EXPIRY_DAYS}d_rule",
              d4.NearExpiryFlag_n.fillna(-1) != rule_near, len(d4), "WARN",
              "dag_05 recomputes it with one threshold")
    log.check("04", "StockoutFlag_Y_has_zero_closing",
              (d4.StockoutFlag_n == 1) & (d4.ClosingQuantityPacks > 0), len(d4), "ERROR")
    log.check("04", "zero_closing_has_StockoutFlag_Y",
              (d4.StockoutFlag_n == 0) & (d4.ClosingQuantityPacks == 0), len(d4), "WARN")
    log.check("03", "OTIF_equals_OnTime_and_InFull",
              d3.OTIFFlag_n != (d3.OnTimeDeliveryFlag_n * d3.InFullDeliveryFlag_n), len(d3), "WARN")

    # ── 9. Numeric ranges ───────────────────────────────────
    qty04 = [c for c in REQUIRED_COLUMNS["04"] if c.endswith("QuantityPacks")
             and c != "AdjustmentQuantityPacks"]
    for c in qty04:
        v = pd.to_numeric(d4[c], errors="coerce")
        log.check("04", f"numeric_non_negative:{c}", v.isna() & d4[c].notna() | (v < 0), len(d4), "ERROR")
    for c in ["ShippedQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks",
              "ShortQuantityPacks", "DistanceMiles", "TransitHours", "FreightCostUSD",
              "FreightCostPerPackUSD"]:
        v = pd.to_numeric(d3[c], errors="coerce")
        log.check("03", f"numeric_non_negative:{c}", v.isna() & d3[c].notna() | (v < 0), len(d3), "ERROR")
    for c in ["ReleasedQuantityPacks", "YieldPct", "DelayDays"]:
        v = pd.to_numeric(d2[c], errors="coerce")
        log.check("02", f"numeric_non_negative:{c}", v.isna() & d2[c].notna() | (v < 0), len(d2), "ERROR")

    log.check("03", "received_le_shipped", d3.ReceivedQuantityPacks > d3.ShippedQuantityPacks, len(d3))
    log.check("04", "available_le_closing", d4.AvailableQuantityPacks > d4.ClosingQuantityPacks, len(d4), "WARN")
    log.check("04", "bin_capacity_positive", pd.to_numeric(d4.AllocatedBinCapacityPacks, errors="coerce") <= 0, len(d4))
    acc = pd.to_numeric(d4.OrderPickingAccuracyPct, errors="coerce")
    log.check("04", "picking_accuracy_0_100", (acc < 0) | (acc > 100), len(d4))
    yp = pd.to_numeric(d2.YieldPct, errors="coerce")
    log.check("02", "yield_pct_0_100", (yp < 0) | (yp > 100), len(d2))
    cost = pd.to_numeric(d2.CostPerReleasedPackUSD, errors="coerce")
    log.check("02", "cost_null_only_on_rejected",
              cost.isna() & (d2.BatchStatus.astype(str).str.strip() != "Rejected"), len(d2), "WARN",
              f"{int(cost.isna().sum())} null costs; dag_05 falls back to DimMedicine.UnitCostPKR")
    log.check("02", "cost_positive", cost.notna() & (cost <= 0), len(d2))

    # Balance identity (do not drop, just measure)
    bal = (d4.OpeningQuantityPacks + d4.PutawayQuantityPacks - d4.ShippedQuantityPacks
           + d4.TransferInQuantityPacks - d4.TransferOutQuantityPacks
           - d4.DamagedQuantityPacks - d4.ExpiredQuantityPacks + d4.AdjustmentQuantityPacks)
    mism = bal != d4.ClosingQuantityPacks
    pct = 100.0 * mism.mean()
    sev = "ERROR" if pct > BALANCE_ERROR_PCT else "WARN"
    log.check("04", "stock_balance_identity", mism, len(d4), sev,
              f"{pct:.2f}% (warn above 0, error above {BALANCE_ERROR_PCT}%)")

    # ── 10. Domain values ───────────────────────────────────
    log.check("04", "WarehouseID_known", ~d4.WarehouseID.isin(KNOWN_WAREHOUSES), len(d4), "ERROR",
              ", ".join(sorted(set(d4.WarehouseID) - KNOWN_WAREHOUSES)))
    log.check("03", "DestinationWarehouseID_known", ~d3.DestinationWarehouseID.isin(KNOWN_WAREHOUSES),
              len(d3), "ERROR")
    log.check("04", "StorageZone_belongs_to_Warehouse",
              d4.StorageZoneID.astype(str).str.split("-").str[0] != d4.WarehouseID, len(d4))
    zone_cold = d4.StorageZoneID.astype(str).str.contains("-COLD-")
    cond_cold = d4.StorageCondition.astype(str).str.startswith("2-8")
    log.check("04", "StorageCondition_matches_zone_type", zone_cold != cond_cold, len(d4))
    # A warehouse's name / GLN / capacity must be constant
    for c in ("WarehouseName", "WarehouseGLN", "WarehouseTotalCapacityPacks"):
        n = d4.groupby("WarehouseID")[c].nunique()
        log.check("04", f"one_{c}_per_warehouse", int((n > 1).sum()), len(n), "ERROR")
    n = d3.groupby("CarrierID")["CarrierName"].nunique()
    log.check("03", "one_CarrierName_per_carrier", int((n > 1).sum()), len(n))
    n = d3.groupby("CarrierID")["TransportMode"].nunique()
    log.check("03", "one_TransportMode_per_carrier", int((n > 1).sum()), len(n), "WARN")

    # ── 11. Referential integrity (cumulative over earlier waves) ──
    prev = prior_waves(folder)
    all02 = _cumulative(data_dir, prev, "02", d2)
    all03 = _cumulative(data_dir, prev, "03", d3)
    all01 = _cumulative(data_dir, prev, "01", frames.get("01"))

    log.check("03", "FK:ProductionBatchID_in_02", ~d3.ProductionBatchID.isin(all02.ProductionBatchID), len(d3))
    log.check("04", "FK:ProductionBatchID_in_02", ~d4.ProductionBatchID.isin(all02.ProductionBatchID), len(d4))
    log.check("04", "FK:InboundShipmentID_in_03", ~d4.InboundShipmentID.isin(all03.ShipmentID), len(d4))
    if all01 is not None and "MedicineID" in all01:
        meds = set(all01.MedicineID.dropna())
        for key, df in (("02", d2), ("03", d3), ("04", d4)):
            log.check(key, "FK:MedicineID_in_master", ~df.MedicineID.isin(meds), len(df))

    # ── 12. Cross-file consistency (what the generator breaks) ──
    # These are WARN: dag_05 decides which column is trusted and logs it.
    pb = all02.drop_duplicates("ProductionBatchID", keep="last").set_index("ProductionBatchID")
    pb_exp, _ = parse_dates(pb["ExpiryDate"])
    pb_rel, _ = parse_dates(pb["BatchReleaseDate"])

    log.check("03", "consistent:MedicineID_equals_batch_medicine",
              d3.MedicineID != d3.ProductionBatchID.map(pb.MedicineID), len(d3), "WARN")
    log.check("03", "consistent:ManufacturingOrderID_equals_batch_MO",
              d3.ManufacturingOrderID != d3.ProductionBatchID.map(pb.ManufacturingOrderID), len(d3), "WARN")
    rel_days = (d3.ActualDeliveryDate - d3.ProductionBatchID.map(pb_rel)).dt.days
    log.check("03", "consistent:delivered_after_batch_release", rel_days < 0, len(d3), "WARN",
              f"min {rel_days.min()} days; dag_05 clamps and logs")

    log.check("04", "consistent:MedicineID_equals_batch_medicine",
              d4.MedicineID != d4.ProductionBatchID.map(pb.MedicineID), len(d4), "WARN")
    log.check("04", "consistent:BatchExpiryDate_equals_batch_expiry",
              d4.BatchExpiryDate != d4.ProductionBatchID.map(pb_exp), len(d4), "WARN")

    ship = all03.drop_duplicates(["ShipmentID", "ShipmentLineNumber"], keep="last")
    j = d4.merge(ship[["ShipmentID", "ShipmentLineNumber", "DestinationWarehouseID", "ProductionBatchID"]],
                 left_on=["InboundShipmentID", "InboundShipmentLineNumber"],
                 right_on=["ShipmentID", "ShipmentLineNumber"], how="left", suffixes=("", "_shp"))
    log.check("04", "FK:InboundShipmentID+LineNumber_in_03", j.ShipmentID.isna(), len(d4))
    log.check("04", "consistent:Warehouse_equals_shipment_destination",
              j.ShipmentID.notna() & (j.WarehouseID != j.DestinationWarehouseID), len(d4), "WARN")
    log.check("04", "consistent:Batch_equals_shipment_batch",
              j.ShipmentID.notna() & (j.ProductionBatchID != j.ProductionBatchID_shp), len(d4), "WARN")
    lots = d4.groupby("WarehouseLotID")
    log.check("04", "consistent:lot_has_one_batch", int((lots.ProductionBatchID.nunique() > 1).sum()),
              lots.ngroups, "WARN")
    log.check("04", "consistent:lot_has_one_warehouse", int((lots.WarehouseID.nunique() > 1).sum()),
              lots.ngroups, "WARN")

    # ── 13. IDs must not collide with earlier waves ─────────
    for key, col, df in (("02", "ProductionBatchID", d2), ("03", "ShipmentID", d3),
                         ("04", "InventorySnapshotID", d4)):
        seen = set()
        for w in prev:
            p = resolve_filepath(data_dir, w, FILE_STEMS[key])
            if p:
                seen |= set(smart_read(p)[col].astype(str))
        log.check(key, f"no_id_overlap_with_earlier_waves:{col}",
                  df[col].astype(str).isin(seen), len(df), "ERROR",
                  f"earlier waves: {', '.join(prev) or 'none'}")

    return _finish(log, run_id, data_dir, metrics_dir, write_metrics, fail_on_error)


def _cumulative(data_dir, prev, key, current):
    parts = []
    for w in prev:
        p = resolve_filepath(data_dir, w, FILE_STEMS[key])
        if p:
            parts.append(smart_read(p))
    if current is not None:
        parts.append(current)
    return pd.concat(parts, ignore_index=True) if parts else None


def _finish(log, run_id, data_dir, metrics_dir, write_metrics, fail_on_error):
    res = pd.DataFrame(log.rows)
    res.insert(0, "RunID", run_id)
    res["MeasuredAt"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    n_fail = int((res.Status == "FAIL").sum())
    n_warn = int((res.Status == "WARN").sum())
    n_pass = int((res.Status == "PASS").sum())
    print(f"\n--- {log.wave}: {n_pass} passed, {n_warn} warnings, {n_fail} errors ---")

    if write_metrics:
        mdir = metrics_dir or os.path.join(data_dir, "exports")
        os.makedirs(mdir, exist_ok=True)
        mfile = os.path.join(mdir, METRICS_FILE_NAME)
        # append only, never overwrite
        res.to_csv(mfile, mode="a", header=not os.path.exists(mfile), index=False)
        print(f"Logged {len(res)} check results to {mfile}")

    if fail_on_error and n_fail:
        failed = res[res.Status == "FAIL"][["SourceFile", "CheckName", "FailedRows", "Detail"]]
        raise InvSourceCheckError(
            f"{n_fail} ERROR checks failed for {log.wave}:\n{failed.to_string(index=False)}")
    return log.rows


if __name__ == "__main__":
    ddir = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DATA_DIR
    which = sys.argv[2] if len(sys.argv) > 2 else "all"
    waves = WAVES if which == "all" else [which]
    exit_code = 0
    for w in waves:
        try:
            run_checks(ddir, w, fail_on_error=True)
        except InvSourceCheckError as e:
            print(f"\n!!! {e}\n")
            exit_code = 1
    sys.exit(exit_code)
