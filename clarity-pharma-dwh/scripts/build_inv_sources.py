"""
Phase 2 (INV) - Step 1b: build consistent inventory source files
================================================================
dag_00 (scripts/generate_data.py) picks ProductionBatchID, ShipmentID and
MedicineID independently on each generated 03 / 04 row. That breaks the links
between files: a warehouse row's medicine and expiry don't match its batch,
its shipment line may not exist, and a lot can belong to many batches.

This script FIXES THE LINKS ONLY. It:
  * reads dag_00's output and never modifies it (data/baseline, data/batch_N),
  * writes a separate, self-contained INV source tree:

        data/inv/baseline/  01, 02, 03, 04   (exact copies; baseline is consistent)
        data/inv/batch_1/   01, 02 copied as-is; 03, 04 rebuilt with correct links
        data/inv/batch_2/   same

  * never overwrites: if data/inv/<wave>/ already exists the wave is skipped,
    so re-running is safe and does nothing. (To rebuild, rename the folder by hand.)
  * does not need dag_00 to dag_03 to run again. It only needs the batch files
    that are already on disk.

What is kept from dag_00 (unchanged values):
  03: ShipmentID, line number, SSCC18, seal, carrier, destination warehouse,
      dispatch / promised / actual dates, all quantities, distance, transit,
      freight cost, OTIF flags, exception reason, cold-chain flags.
  04: InventorySnapshotID, SnapshotDate, WarehouseID (+ GLN, name, capacity),
      every quantity column, StockoutFlag, FEFO flag, cycle-count columns,
      dock-to-stock, picking accuracy, bin capacity.

What is re-linked (same rules the baseline data follows):
  03: each line gets a Released production batch that was released before the
      dispatch date, is not expiring within 180 days of delivery, and has the
      same cold-chain type as the line (cold lines only go to WH006 with
      refrigerated / air carriers in the source). Then ManufacturingOrderID,
      MedicineID, GTIN14 and OriginPlant* come from that batch.
  04: each row gets an inbound shipment line delivered to the SAME warehouse
      on or before the SnapshotDate, with the same zone type (cold/ambient) and
      a batch that has not expired. One lot per shipment line (as in the
      baseline), one zone per lot. Then ProductionBatchID, MedicineID, GTIN14,
      BatchExpiryDate, DaysToExpiry, NearExpiryFlag (180-day rule, Y/N),
      InventoryStatus and WarehouseActivityStatus follow from it.
      Where possible a lot is not used twice on the same day. When it can't be
      avoided, the extra row becomes a split lot (a new WarehouseLotID for the
      same shipment line, batch, zone and expiry), so the grain stays one row
      per lot per day. Splits are listed in data/inv/<wave>/_lot_splits_04.csv.

Checks (fail loudly, before anything is written):
  * inputs exist with the required columns
  * row counts in == row counts out, IDs in == IDs out, no duplicate IDs
  * every column marked "kept" is identical to the input
  * 0 broken links after the fix (batch/medicine/expiry/MO/plant/shipment/warehouse/lot)
  * 0 lots that appear twice on the same day
  * after writing, the full Step 1 checker (inv_source_checks.py) is run on
    the new folder and must report 0 errors
A per-wave summary is appended to data/exports/inv_fix_metrics.csv and the
row-level before/after changes are written to data/inv/<wave>/_changes_03.csv
and _changes_04.csv for audit.

Run by hand:
    python build_inv_sources.py /opt/airflow/data          # all waves
    python build_inv_sources.py /opt/airflow/data batch_1  # one wave
Use from Airflow later:
    from build_inv_sources import build_wave
    build_wave("/opt/airflow/data", "batch_1")
"""

import bisect
import os
import shutil
import sys
from datetime import datetime

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from inv_source_checks import (  # noqa: E402
    FILE_STEMS, REQUIRED_COLUMNS, WAVES, InvSourceCheckError, parse_dates,
    resolve_filepath, run_checks, smart_read,
)

DEFAULT_DATA_DIR = "/opt/airflow/data"
INV_SUBDIR = "inv"
SEED = 2026
NEAR_EXPIRY_DAYS = 180
LOT_SPLITS_FILE = "_lot_splits_04.csv"   # audit of split lots, one row per moved row
LOT_SPLIT_COLS = ["InventorySnapshotID", "SnapshotDate", "BaseWarehouseLotID", "SplitRank",
                  "NewWarehouseLotID"]
MIN_SHELF_LIFE_AT_DELIVERY = 180     # days a batch must still have when delivered
RELEASE_LOOKBACK_DAYS = 120          # prefer batches released this recently
DELIVERY_LOOKBACK_DAYS = 120         # prefer lots delivered this recently

KEEP_03 = ["ShipmentID", "ShipmentLineNumber", "SSCC18", "DestinationWarehouseID",
           "CarrierID", "CarrierName", "TransportMode", "ColdChainRequiredFlag",
           "DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate",
           "ShippedQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks",
           "ShortQuantityPacks", "DistanceMiles", "TransitHours", "OnTimeDeliveryFlag",
           "InFullDeliveryFlag", "OTIFFlag", "FreightCostUSD", "FreightCostPerPackUSD",
           "SealNumber", "TemperatureMonitoringRequiredFlag", "TemperatureExcursionFlag",
           "DeliveryExceptionReason"]
KEEP_04 = ["InventorySnapshotID", "SnapshotDate", "WarehouseID", "WarehouseGLN",
           "WarehouseName", "OpeningQuantityPacks", "ReceivedQuantityPacks",
           "PutawayQuantityPacks", "QuarantineQuantityPacks", "AvailableQuantityPacks",
           "ReservedQuantityPacks", "PickedQuantityPacks", "ShippedQuantityPacks",
           "TransferInQuantityPacks", "TransferOutQuantityPacks", "DamagedQuantityPacks",
           "ExpiredQuantityPacks", "AdjustmentQuantityPacks", "ClosingQuantityPacks",
           "StockoutFlag", "FEFOComplianceFlag", "CycleCountPerformedFlag",
           "CycleCountVariancePacks", "DockToStockHours", "OrderPickingAccuracyPct",
           "AllocatedBinCapacityPacks", "WarehouseTotalCapacityPacks"]


class InvBuildError(Exception):
    """Raised when a pre- or post-check fails. Nothing is written in that case."""


def _check(cond_ok, msg, problems):
    status = "ok  " if cond_ok else "FAIL"
    print(f"  [{status}] {msg}")
    if not cond_ok:
        problems.append(msg)


def _is_yes(series):
    return series.astype("string").str.strip().str.upper().isin(["Y", "1", "1.0", "TRUE"])


# ──────────────────────────────────────────────
# Inputs
# ──────────────────────────────────────────────
def _read_wave(src_dir, wave, keys=("01", "02", "03", "04")):
    out = {}
    for k in keys:
        p = resolve_filepath(src_dir, wave, FILE_STEMS[k])
        if p is None:
            raise InvBuildError(f"missing input {FILE_STEMS[k]} (.xlsx/.csv) in {src_dir}/{wave}")
        out[k] = (p, smart_read(p))
    return out


def _cum_02(inv_dir, src_dir, wave):
    """All production batches up to and including this wave."""
    parts = []
    for w in WAVES[:WAVES.index(wave) + 1]:
        p = resolve_filepath(src_dir, w, FILE_STEMS["02"])
        parts.append(smart_read(p))
    d2 = pd.concat(parts, ignore_index=True).drop_duplicates("ProductionBatchID", keep="last")
    for c in ("BatchReleaseDate", "ExpiryDate"):
        d2[c], bad = parse_dates(d2[c])
        if bad:
            raise InvBuildError(f"02 {c}: {bad} dates could not be parsed")
    return d2


def _cum_master(src_dir, wave):
    parts = []
    for w in WAVES[:WAVES.index(wave) + 1]:
        p = resolve_filepath(src_dir, w, FILE_STEMS["01"])
        parts.append(smart_read(p))
    m = pd.concat(parts, ignore_index=True)
    return m.drop_duplicates("MedicineID", keep="first").set_index("MedicineID")


def _cum_inv(inv_dir, waves, key):
    parts = []
    for w in waves:
        p = resolve_filepath(inv_dir, w, FILE_STEMS[key])
        if p is None:
            raise InvBuildError(f"{inv_dir}/{w} has no {FILE_STEMS[key]}: build {w} first")
        parts.append(smart_read(p))
    return pd.concat(parts, ignore_index=True) if parts else None


# ──────────────────────────────────────────────
# 03: re-link each shipment line to a valid batch
# ──────────────────────────────────────────────
def fix_03(d3_in, d2_cum, master, plant_map, rng):
    d3 = d3_in.copy()
    disp, _ = parse_dates(d3.DispatchDate)
    deliv, _ = parse_dates(d3.ActualDeliveryDate)
    cold_line = _is_yes(d3.ColdChainRequiredFlag).to_numpy()

    pool = d2_cum[d2_cum.BatchStatus.astype(str).str.strip() == "Released"].copy()
    pool["cold"] = _is_yes(pool.MedicineID.map(master.ColdChainFlag)).to_numpy()
    pool = pool.sort_values("BatchReleaseDate").reset_index(drop=True)
    pb_index = pool.set_index("ProductionBatchID")

    new_pb, reason = [], []
    for i in range(len(d3)):
        cand = pool[(pool.cold == cold_line[i])
                    & (pool.BatchReleaseDate <= disp.iloc[i])
                    & (pool.ExpiryDate > deliv.iloc[i] + pd.Timedelta(days=MIN_SHELF_LIFE_AT_DELIVERY))]
        orig = d3.ProductionBatchID.iloc[i]
        if orig in cand.ProductionBatchID.values:
            new_pb.append(orig); reason.append("kept"); continue
        recent = cand[cand.BatchReleaseDate >= disp.iloc[i] - pd.Timedelta(days=RELEASE_LOOKBACK_DAYS)]
        if len(recent):
            new_pb.append(rng.choice(recent.ProductionBatchID.values)); reason.append("recent_batch")
        elif len(cand):
            new_pb.append(cand.ProductionBatchID.iloc[-1]); reason.append("latest_batch")
        else:
            new_pb.append(orig); reason.append("NO_VALID_BATCH")

    d3["ProductionBatchID"] = new_pb
    b = pb_index.reindex(d3.ProductionBatchID)
    d3["ManufacturingOrderID"] = b.ManufacturingOrderID.values
    d3["MedicineID"] = b.MedicineID.values
    d3["GTIN14"] = b.GTIN14.values
    d3["OriginPlantID"] = b.PlantID.values
    d3["OriginPlantGLN"] = d3.OriginPlantID.map(plant_map.OriginPlantGLN).fillna(d3_in.OriginPlantGLN).values
    d3["OriginPlantName"] = d3.OriginPlantID.map(plant_map.OriginPlantName).fillna(d3_in.OriginPlantName).values

    changes = pd.DataFrame({
        "ShipmentID": d3.ShipmentID, "ShipmentLineNumber": d3.ShipmentLineNumber,
        "Action": reason,
        "OldProductionBatchID": d3_in.ProductionBatchID, "NewProductionBatchID": d3.ProductionBatchID,
        "OldMedicineID": d3_in.MedicineID, "NewMedicineID": d3.MedicineID,
        "OldManufacturingOrderID": d3_in.ManufacturingOrderID,
        "NewManufacturingOrderID": d3.ManufacturingOrderID,
    })
    return d3, changes


# ──────────────────────────────────────────────
# 04: re-link each warehouse row to a delivered lot
# ──────────────────────────────────────────────
def fix_04(d4_in, lines, d2_cum, master, lot_info, next_lot_no, rng):
    """
    lines    : all shipment lines up to this wave (fixed), one row per ShipmentID+Line
    lot_info : dict (ShipmentID, Line) -> {"lot": id, "zone": id, "cond": text}
               pre-filled from earlier waves; new lots are added here.
    """
    d4 = d4_in.copy()
    snap, _ = parse_dates(d4.SnapshotDate)
    pb = d2_cum.set_index("ProductionBatchID")

    ln = lines.copy()
    ln["deliv"], _ = parse_dates(ln.ActualDeliveryDate)
    ln["cold"] = _is_yes(ln.ColdChainRequiredFlag).to_numpy()
    ln["expiry"] = ln.ProductionBatchID.map(pb.ExpiryDate)
    ln = ln.sort_values("deliv").reset_index(drop=True)
    groups = {}
    for (wh, cold), g in ln.groupby(["DestinationWarehouseID", "cold"]):
        groups[(wh, cold)] = (g.deliv.tolist(), g.reset_index(drop=True))

    zone_cold = d4.StorageZoneID.astype(str).str.contains("-COLD-").to_numpy()
    used = set()               # (lot, snapshot date) already used
    picks, reason = [], []
    for i in range(len(d4)):
        key = (d4.WarehouseID.iloc[i], bool(zone_cold[i]))
        s = snap.iloc[i]
        if key not in groups:
            picks.append(None); reason.append("NO_LINE_FOR_WAREHOUSE_ZONE"); continue
        dates, g = groups[key]
        hi = bisect.bisect_right(dates, s)                     # delivered on/before snapshot
        cand = g.iloc[:hi]
        cand = cand[cand.expiry > s]                           # not expired yet
        if cand.empty:
            picks.append(None); reason.append("NO_DELIVERED_LINE"); continue
        recent = cand[cand.deliv >= s - pd.Timedelta(days=DELIVERY_LOOKBACK_DAYS)]
        tier, why = (recent, "recent_lot") if len(recent) else (cand.tail(10), "older_lot")

        def lot_of(r):
            k = (r.ShipmentID, int(r.ShipmentLineNumber))
            return lot_info[k]["lot"] if k in lot_info else f"NEW:{k}"

        free = [j for j in range(len(tier)) if (lot_of(tier.iloc[j]), s) not in used]
        if not free and len(cand) > len(tier):
            # every recent lot already used today: try an older lot still in stock
            # (delivered within a year) before accepting a duplicate lot-day
            older = cand[cand.deliv >= s - pd.Timedelta(days=365)]
            older_free = [j for j in range(len(older)) if (lot_of(older.iloc[j]), s) not in used]
            if older_free:
                tier, free, why = older, older_free, "older_lot"
        if free:
            j = int(rng.choice(free))
        else:
            j = int(rng.integers(len(tier))); why += "_dup_lot_day"
        r = tier.iloc[j]
        k = (r.ShipmentID, int(r.ShipmentLineNumber))
        if k not in lot_info:                                  # new lot for this line
            lot_info[k] = {"lot": f"WHLOT-{next_lot_no:07d}",
                           "zone": d4.StorageZoneID.iloc[i],
                           "cond": d4.StorageCondition.iloc[i]}
            next_lot_no += 1
        used.add((lot_info[k]["lot"], s))
        picks.append(r); reason.append(why)

    ok = [p is not None for p in picks]
    get = lambda attr: [getattr(p, attr) if p is not None else None for p in picks]  # noqa: E731
    ship_ids, line_nos = get("ShipmentID"), get("ShipmentLineNumber")
    keys = [(a, int(b)) if a is not None else None for a, b in zip(ship_ids, line_nos)]

    d4["InboundShipmentID"] = np.where(ok, ship_ids, d4_in.InboundShipmentID)
    d4["InboundShipmentLineNumber"] = np.where(ok, line_nos, d4_in.InboundShipmentLineNumber).astype(int)
    d4["WarehouseLotID"] = [lot_info[k]["lot"] if k else o for k, o in zip(keys, d4_in.WarehouseLotID)]
    d4["StorageZoneID"] = [lot_info[k]["zone"] if k else o for k, o in zip(keys, d4_in.StorageZoneID)]
    d4["StorageCondition"] = [lot_info[k]["cond"] if k else o for k, o in zip(keys, d4_in.StorageCondition)]
    d4["ProductionBatchID"] = np.where(ok, get("ProductionBatchID"), d4_in.ProductionBatchID)

    b = pb.reindex(d4.ProductionBatchID)
    d4["MedicineID"] = b.MedicineID.values
    d4["GTIN14"] = b.GTIN14.values
    expiry = pd.to_datetime(b.ExpiryDate.values)
    d4["BatchExpiryDate"] = pd.DatetimeIndex(expiry).strftime("%Y-%m-%d")
    days_left = (pd.DatetimeIndex(expiry) - pd.DatetimeIndex(snap)).days
    d4["DaysToExpiry"] = days_left
    d4["NearExpiryFlag"] = np.where(days_left <= NEAR_EXPIRY_DAYS, "Y", "N")

    # InventoryStatus: same precedence the baseline follows
    closing = d4.ClosingQuantityPacks.to_numpy()
    quar = d4.QuarantineQuantityPacks.to_numpy()
    status = np.select(
        [days_left <= 0, closing == 0, quar > 0, days_left <= NEAR_EXPIRY_DAYS],
        ["Expired", "Depleted", "Quarantined", "Near expiry"], default="Available")
    d4["InventoryStatus"] = status
    act = d4_in.WarehouseActivityStatus.astype(str).to_numpy()
    quar_acts = {"Receive and putaway", "Storage monitoring", "Cycle count"}
    d4["WarehouseActivityStatus"] = np.select(
        [status == "Expired", status == "Quarantined"],
        ["Expiry disposal pending",
         np.where(np.isin(act, list(quar_acts)), act, "Storage monitoring")],
        default="Pick and dispatch")

    changes = pd.DataFrame({
        "InventorySnapshotID": d4.InventorySnapshotID, "SnapshotDate": d4.SnapshotDate,
        "Action": reason,
        "OldInboundShipmentID": d4_in.InboundShipmentID, "NewInboundShipmentID": d4.InboundShipmentID,
        "OldWarehouseLotID": d4_in.WarehouseLotID, "NewWarehouseLotID": d4.WarehouseLotID,
        "OldProductionBatchID": d4_in.ProductionBatchID, "NewProductionBatchID": d4.ProductionBatchID,
        "OldMedicineID": d4_in.MedicineID, "NewMedicineID": d4.MedicineID,
        "OldBatchExpiryDate": d4_in.BatchExpiryDate, "NewBatchExpiryDate": d4.BatchExpiryDate,
        "OldInventoryStatus": d4_in.InventoryStatus, "NewInventoryStatus": d4.InventoryStatus,
    })
    return d4, changes, next_lot_no


# ──────────────────────────────────────────────
# In-memory checks before writing
# ──────────────────────────────────────────────
def lot_number(lot_ids):
    """WHLOT-0001234 -> 1234 (NaN for anything else)."""
    return pd.to_numeric(pd.Series(lot_ids, dtype="object").astype(str)
                         .str.extract(r"^WHLOT-(\d{7})$")[0], errors="coerce")


def read_lot_splits(inv_dir, waves):
    """Split lots already decided in earlier waves: {(base lot, rank): new lot}."""
    known = {}
    for w in waves:
        p = os.path.join(inv_dir, w, LOT_SPLITS_FILE)
        if os.path.exists(p):
            sp = pd.read_csv(p, dtype=str)
            for r in sp.itertuples(index=False):
                known[(r.BaseWarehouseLotID, int(r.SplitRank))] = r.NewWarehouseLotID
    return known


def split_dup_lot_days(d4, next_lot_no, known=None):
    """
    Keep one row per lot per day. When a lot has n > 1 rows on one day (the
    fixer found no other free lot), rows 2..n (ordered by InventorySnapshotID)
    get split lots: rank 2 of lot X is the same new lot on every day, and in
    every wave if `known` (from earlier waves) already has it. Only
    WarehouseLotID changes: batch, zone, expiry, shipment line and every
    quantity stay as they are. Deterministic, so a re-run gives the same IDs.

    Returns (new WarehouseLotID series aligned to d4, splits DataFrame, next_lot_no).
    """
    known = dict(known or {})
    snap, _ = parse_dates(d4.SnapshotDate)
    work = pd.DataFrame({"InventorySnapshotID": d4.InventorySnapshotID.astype(str).values,
                         "SnapshotDate": snap.dt.strftime("%Y-%m-%d").values,
                         "Lot": d4.WarehouseLotID.astype(str).values}, index=d4.index)
    work = work.sort_values(["Lot", "SnapshotDate", "InventorySnapshotID"])
    work["Rank"] = work.groupby(["Lot", "SnapshotDate"]).cumcount() + 1
    extra = work[work.Rank > 1]
    for key in sorted(set(zip(extra.Lot, extra.Rank))):       # same order every run
        if key not in known:
            known[key] = f"WHLOT-{next_lot_no:07d}"
            next_lot_no += 1
    new_lot = d4.WarehouseLotID.astype(str).copy()
    if len(extra):
        new_lot.loc[extra.index] = [known[(l, r)] for l, r in zip(extra.Lot, extra.Rank)]
    splits = pd.DataFrame({"InventorySnapshotID": extra.InventorySnapshotID.values,
                           "SnapshotDate": extra.SnapshotDate.values,
                           "BaseWarehouseLotID": extra.Lot.values,
                           "SplitRank": extra.Rank.values,
                           "NewWarehouseLotID": new_lot.loc[extra.index].values},
                          columns=LOT_SPLIT_COLS)
    return new_lot, splits.sort_values(["SnapshotDate", "InventorySnapshotID"]).reset_index(drop=True), next_lot_no


def verify(d3_in, d3, d4_in, d4, lines_all, d2_cum):
    problems = []
    print("  post-fix checks (before writing):")
    _check(len(d3) == len(d3_in), f"03 row count kept ({len(d3_in):,} -> {len(d3):,})", problems)
    _check(len(d4) == len(d4_in), f"04 row count kept ({len(d4_in):,} -> {len(d4):,})", problems)
    _check(list(d3.columns) == list(d3_in.columns), "03 same columns, same order", problems)
    _check(list(d4.columns) == list(d4_in.columns), "04 same columns, same order", problems)
    _check(set(d4.InventorySnapshotID) == set(d4_in.InventorySnapshotID)
           and not d4.InventorySnapshotID.duplicated().any(), "04 InventorySnapshotIDs identical and unique", problems)
    _check(set(zip(d3.ShipmentID, d3.ShipmentLineNumber)) == set(zip(d3_in.ShipmentID, d3_in.ShipmentLineNumber))
           and not d3.duplicated(["ShipmentID", "ShipmentLineNumber"]).any(),
           "03 ShipmentID+Line identical and unique", problems)
    for c in KEEP_03:
        _check(d3[c].astype(str).equals(d3_in[c].astype(str)), f"03 kept unchanged: {c}", problems)
    for c in KEEP_04:
        _check(d4[c].astype(str).equals(d4_in[c].astype(str)), f"04 kept unchanged: {c}", problems)

    pb = d2_cum.set_index("ProductionBatchID")
    disp, _ = parse_dates(d3.DispatchDate)
    deliv, _ = parse_dates(d3.ActualDeliveryDate)
    _check(d3.ProductionBatchID.isin(pb.index).all(), "03 every batch exists in 02", problems)
    _check((d3.MedicineID == d3.ProductionBatchID.map(pb.MedicineID)).all(), "03 medicine = batch medicine", problems)
    _check((d3.ManufacturingOrderID == d3.ProductionBatchID.map(pb.ManufacturingOrderID)).all(),
           "03 order = batch order", problems)
    _check((d3.OriginPlantID == d3.ProductionBatchID.map(pb.PlantID)).all(), "03 plant = batch plant", problems)
    _check((d3.ProductionBatchID.map(pb.BatchReleaseDate) <= disp).all(), "03 dispatched after batch release", problems)
    _check((d3.ProductionBatchID.map(pb.ExpiryDate) > deliv).all(), "03 batch not expired at delivery", problems)
    _check((d3.ProductionBatchID.map(pb.BatchStatus).astype(str).str.strip() == "Released").all(),
           "03 only Released batches shipped", problems)

    snap, _ = parse_dates(d4.SnapshotDate)
    exp, _ = parse_dates(d4.BatchExpiryDate)
    j = d4.merge(lines_all[["ShipmentID", "ShipmentLineNumber", "DestinationWarehouseID", "ProductionBatchID",
                            "ActualDeliveryDate"]],
                 left_on=["InboundShipmentID", "InboundShipmentLineNumber"],
                 right_on=["ShipmentID", "ShipmentLineNumber"], how="left", suffixes=("", "_shp"))
    j_deliv, _ = parse_dates(j.ActualDeliveryDate)
    _check(j.ShipmentID.notna().all(), "04 every shipment line exists in 03", problems)
    _check((j.WarehouseID == j.DestinationWarehouseID).all(), "04 warehouse = shipment destination", problems)
    _check((j.ProductionBatchID == j.ProductionBatchID_shp).all(), "04 batch = shipment batch", problems)
    _check((j_deliv.values <= snap.values).all(), "04 snapshot on/after delivery", problems)
    _check((d4.MedicineID == d4.ProductionBatchID.map(pb.MedicineID)).all(), "04 medicine = batch medicine", problems)
    _check((exp == d4.ProductionBatchID.map(pb.ExpiryDate)).all(), "04 expiry = batch expiry", problems)
    _check(((exp - snap).dt.days == d4.DaysToExpiry).all(), "04 DaysToExpiry = expiry - snapshot", problems)
    lots = d4.groupby("WarehouseLotID")
    _check((lots.ProductionBatchID.nunique() == 1).all(), "04 one batch per lot", problems)
    _check((lots.WarehouseID.nunique() == 1).all(), "04 one warehouse per lot", problems)
    _check((lots.StorageZoneID.nunique() == 1).all(), "04 one zone per lot", problems)
    _check((d4.StorageZoneID.str.split("-").str[0] == d4.WarehouseID).all(), "04 zone belongs to warehouse", problems)
    dup = int(d4.duplicated(["WarehouseLotID", "SnapshotDate"]).sum())
    _check(dup == 0, f"04 one row per lot per day ({dup:,} extra rows; was "
           f"{int(d4_in.duplicated(['WarehouseLotID', 'SnapshotDate']).sum()):,} before the fix)", problems)
    _check(lot_number(d4.WarehouseLotID).notna().all(), "04 every lot ID is WHLOT-nnnnnnn", problems)
    if problems:
        raise InvBuildError("post-fix checks failed, nothing written:\n  - " + "\n  - ".join(problems))
    return dup


# ──────────────────────────────────────────────
# One wave
# ──────────────────────────────────────────────
def build_wave(data_dir=DEFAULT_DATA_DIR, wave="batch_1", run_source_checks=True):
    inv_dir = os.path.join(data_dir, INV_SUBDIR)
    out_dir = os.path.join(inv_dir, wave)
    print(f"\n=== Build INV sources: {wave} -> {out_dir} ===")
    if os.path.exists(out_dir):
        print(f"  {out_dir} already exists: skipped (never overwritten).")
        return {"wave": wave, "status": "skipped_exists"}

    inputs = _read_wave(data_dir, wave)
    print("  pre-checks:")
    problems = []
    for k in ("02", "03", "04"):
        missing = [c for c in REQUIRED_COLUMNS[k] if c not in inputs[k][1].columns]
        _check(not missing, f"{FILE_STEMS[k]} has required columns {missing or ''}", problems)
        _check(len(inputs[k][1]) > 0, f"{FILE_STEMS[k]} not empty ({len(inputs[k][1]):,} rows)", problems)
    if problems:
        raise InvBuildError("pre-checks failed:\n  - " + "\n  - ".join(problems))

    tmp_dir = os.path.join(inv_dir, f"_tmp_{wave}_{datetime.now():%Y%m%d%H%M%S}")
    os.makedirs(tmp_dir)
    summary = {"Wave": wave, "RunAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}

    if wave == "baseline":
        # Baseline is already consistent: straight copies
        for k in ("01", "02", "03", "04"):
            shutil.copy2(inputs[k][0], tmp_dir)
        summary.update({"Rows03": len(inputs["03"][1]), "Rows04": len(inputs["04"][1]),
                        "Relinked03": 0, "Relinked04": 0})
    else:
        prev = WAVES[:WAVES.index(wave)]
        for w in prev:
            if not os.path.isdir(os.path.join(inv_dir, w)):
                shutil.rmtree(tmp_dir)
                raise InvBuildError(f"build {w} before {wave} (lots and shipment lines carry over)")
        rng = np.random.default_rng(SEED + WAVES.index(wave))
        d2_cum = _cum_02(inv_dir, data_dir, wave)
        master = _cum_master(data_dir, wave)
        prev03 = _cum_inv(inv_dir, prev, "03")
        prev04 = _cum_inv(inv_dir, prev, "04")
        plant_map = prev03.drop_duplicates("OriginPlantID").set_index("OriginPlantID")

        d3_in, d4_in = inputs["03"][1], inputs["04"][1]
        d3, ch3 = fix_03(d3_in, d2_cum, master, plant_map, rng)

        lines_all = pd.concat([prev03, d3], ignore_index=True)
        lot_info = {}
        known_splits = read_lot_splits(inv_dir, prev)
        split_ids = set(known_splits.values())
        # base lot of each shipment line (split lots never become the line's lot)
        first = (prev04[~prev04.WarehouseLotID.astype(str).isin(split_ids)]
                 .drop_duplicates(["InboundShipmentID", "InboundShipmentLineNumber"]))
        for r in first.itertuples(index=False):
            lot_info[(r.InboundShipmentID, int(r.InboundShipmentLineNumber))] = {
                "lot": r.WarehouseLotID, "zone": r.StorageZoneID, "cond": r.StorageCondition}
        next_lot = int(lot_number(prev04.WarehouseLotID).max()) + 1
        d4, ch4, next_lot = fix_04(d4_in, lines_all, d2_cum, master, lot_info, next_lot, rng)
        # one row per lot per day: extra rows of a lot-day become split lots
        d4["WarehouseLotID"], splits, next_lot = split_dup_lot_days(d4, next_lot, known_splits)
        moved = ch4.InventorySnapshotID.isin(set(splits.InventorySnapshotID))
        ch4["NewWarehouseLotID"] = d4["WarehouseLotID"].values
        ch4.loc[moved, "Action"] = ch4.loc[moved, "Action"] + "+split_lot"

        dup = verify(d3_in, d3, d4_in, d4, lines_all, d2_cum)

        shutil.copy2(inputs["01"][0], tmp_dir)
        shutil.copy2(inputs["02"][0], tmp_dir)
        d3.to_csv(os.path.join(tmp_dir, FILE_STEMS["03"] + ".csv"), index=False)
        d4.to_csv(os.path.join(tmp_dir, FILE_STEMS["04"] + ".csv"), index=False)
        ch3.to_csv(os.path.join(tmp_dir, "_changes_03.csv"), index=False)
        ch4.to_csv(os.path.join(tmp_dir, "_changes_04.csv"), index=False)
        splits.to_csv(os.path.join(tmp_dir, LOT_SPLITS_FILE), index=False)

        summary.update({
            "Rows03": len(d3), "Rows04": len(d4),
            "Relinked03": int((ch3.OldProductionBatchID != ch3.NewProductionBatchID).sum()),
            "Medicine03Changed": int((ch3.OldMedicineID != ch3.NewMedicineID).sum()),
            "Relinked04": int((ch4.OldInboundShipmentID != ch4.NewInboundShipmentID).sum()),
            "Medicine04Changed": int((ch4.OldMedicineID != ch4.NewMedicineID).sum()),
            "Expiry04Changed": int((ch4.OldBatchExpiryDate.astype(str) != ch4.NewBatchExpiryDate).sum()),
            "Status04Changed": int((ch4.OldInventoryStatus != ch4.NewInventoryStatus).sum()),
            "NewLots": len(set(d4.WarehouseLotID) - set(prev04.WarehouseLotID)),
            "DupLotDayAfter": dup,
            "SplitLotRows": len(splits),
            "SplitLots": int(splits.NewWarehouseLotID.nunique()),
            "Actions03": ch3.Action.value_counts().to_dict(),
            "Actions04": ch4.Action.value_counts().to_dict(),
        })
        for a in ("NO_VALID_BATCH",):
            if (ch3.Action == a).any():
                shutil.rmtree(tmp_dir)
                raise InvBuildError(f"03: {(ch3.Action == a).sum()} lines have {a}")
        bad04 = ch4.Action.str.startswith("NO_")
        if bad04.any():
            shutil.rmtree(tmp_dir)
            raise InvBuildError(f"04: {int(bad04.sum())} rows could not be linked: "
                                f"{ch4.Action[bad04].value_counts().to_dict()}")

    os.rename(tmp_dir, out_dir)     # appears all at once, never half-written
    print(f"  wrote {out_dir}")
    for k, v in summary.items():
        print(f"    {k}: {v}")

    mdir = os.path.join(data_dir, "exports")
    os.makedirs(mdir, exist_ok=True)
    mfile = os.path.join(mdir, "inv_fix_metrics.csv")
    row = {k: (str(v) if isinstance(v, dict) else v) for k, v in summary.items()}
    pd.DataFrame([row]).to_csv(mfile, mode="a", header=not os.path.exists(mfile), index=False)

    if run_source_checks:
        # Must be clean now. Raises InvSourceCheckError if any ERROR check fails.
        run_checks(inv_dir, wave, fail_on_error=True, metrics_dir=mdir)
    summary["status"] = "built"
    return summary


if __name__ == "__main__":
    ddir = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DATA_DIR
    which = sys.argv[2] if len(sys.argv) > 2 else "all"
    try:
        for w in (WAVES if which == "all" else [which]):
            build_wave(ddir, w)
    except (InvBuildError, InvSourceCheckError) as e:
        print(f"\n!!! {e}")
        sys.exit(1)
