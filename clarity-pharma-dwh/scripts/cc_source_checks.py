"""
Phase 3 (CC) - Step 1: checks for the cold chain source files
=============================================================
Checks data/cc/<wave>/ BEFORE anything is loaded into staging:

  07_iot_streaming_data.csv   sensor readings
  _shipment_vehicle.csv       which (made-up) vehicle carried each shipment
  _test_breaches.csv          the labelled test breaches   (batch_1, batch_2)
  _dirty_rows.csv             the rows that dag_07 must reject (batch_1, batch_2)

It only READS those files (and data/inv/<wave>/03). The one thing it writes is
an append-only log: data/exports/cc_source_check_metrics.csv

ERROR -> the wave must not be loaded (exit code 1, or CcSourceCheckError).
WARN  -> known quirk, logged, the load goes on.
INFO  -> a figure kept for the report.

By hand:
    python cc_source_checks.py /opt/airflow/data            # all waves
    python cc_source_checks.py /opt/airflow/data batch_1    # one wave
From a DAG (first task of dag_07):
    from cc_source_checks import run_checks, reject_reasons
"""

import os
import sys
from datetime import datetime

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from inv_source_checks import FILE_STEMS, WAVES, resolve_filepath, smart_read  # noqa: E402

DEFAULT_DATA_DIR = "/opt/airflow/data"
CC_SUBDIR = "cc"
INV_SUBDIR = "inv"
METRICS_FILE_NAME = "cc_source_check_metrics.csv"
IOT_FILE = "07_iot_streaming_data.csv"
VEHICLE_FILE = "_shipment_vehicle.csv"
TEST_FILE = "_test_breaches.csv"
DIRTY_FILE = "_dirty_rows.csv"

IOT_COLUMNS = [
    "SensorReadingID", "DeviceID", "DeviceType", "AssetType", "ShipmentID", "SSCC18",
    "WarehouseID", "StorageZoneID", "EventTimestampUTC", "IngestionTimestampUTC",
    "EventSequenceNumber", "TemperatureC", "RelativeHumidityPct", "Latitude", "Longitude",
    "DoorOpenFlag", "ShockG", "BatteryLevelPct", "SignalStrengthDbm", "StorageMinTempC",
    "StorageMaxTempC", "MaxHumidityPct", "TemperatureBreachFlag", "HumidityBreachFlag",
    "ThresholdBreachFlag", "AlertSeverity", "ReadingQuality", "DataLatencySeconds",
    "LateArrivalFlag", "SourceStream"]

# Zone loggers read inside the wave. Trucks that leave in the last days of a
# wave keep reading until they arrive, so their readings may run past its end.
WAVE_WINDOWS = {
    "baseline": ("2023-01-01", "2026-01-01"),
    "batch_1": ("2026-01-01", "2026-07-01"),
    "batch_2": ("2026-07-01", "2027-01-01"),
}
ZONE_STEP_MIN = 180
ZONE_LOGGERS = 24
SHOCK_LIMIT_G = 2.5
TEMP_RANGE = (-30.0, 60.0)       # outside this the sensor is broken, not the fridge
VEHICLES_PER_CARRIER = 4


class CcSourceCheckError(Exception):
    """Raised when at least one ERROR check fails for a wave."""


# ──────────────────────────────────────────────
# Shared rules (also used by build_cc_sources.py and the Phase 3 DAGs)
# ──────────────────────────────────────────────
def vehicle_id(shipment_id, carrier_id):
    """Made-up fleet: 4 vehicles per carrier, picked by a fixed rule, e.g. VEH-CAR04-03."""
    number = int(str(shipment_id).rsplit("-", 1)[-1])
    return f"VEH-{carrier_id}-{number % VEHICLES_PER_CARRIER + 1:02d}"


def read_iot(path):
    """Everything as text, so a value like ERR_NAN survives until it is validated."""
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def reject_reasons(df, seen_ids=()):
    """One value per row: '' = good, otherwise why the row must be rejected.
    df has text columns (read_iot). seen_ids = reading IDs that are already loaded."""
    temp = pd.to_numeric(df.TemperatureC, errors="coerce")
    hum = pd.to_numeric(df.RelativeHumidityPct, errors="coerce")
    shock = pd.to_numeric(df.ShockG, errors="coerce")
    ts = pd.to_datetime(df.EventTimestampUTC, format="%Y-%m-%dT%H:%M:%SZ", errors="coerce")
    dup = df.SensorReadingID.duplicated(keep="first") | df.SensorReadingID.isin(set(seen_ids))
    return pd.Series(np.select(
        [df.SensorReadingID.str.strip() == "", df.DeviceID.str.strip() == "", ts.isna(),
         temp.isna(), ~temp.between(*TEMP_RANGE),
         hum.isna() | ~hum.between(0, 100), shock.isna() | (shock < 0), dup],
        ["NULL_READING_ID", "NULL_DEVICE_ID", "BAD_TIMESTAMP",
         "TEMP_NOT_A_NUMBER", "TEMP_IMPOSSIBLE",
         "HUMIDITY_INVALID", "SHOCK_INVALID", "DUPLICATE_READING"], default=""), index=df.index)


def typed(df):
    """Good rows with real numbers and timestamps."""
    out = df.copy()
    for c in ("TemperatureC", "RelativeHumidityPct", "ShockG", "StorageMinTempC", "StorageMaxTempC",
              "MaxHumidityPct", "DataLatencySeconds", "EventSequenceNumber", "BatteryLevelPct"):
        out[c] = pd.to_numeric(out[c])
    for c in ("EventTimestampUTC", "IngestionTimestampUTC"):
        out[c] = pd.to_datetime(out[c], format="%Y-%m-%dT%H:%M:%SZ")
    return out


def find_breaches(good):
    """Out-of-range readings in a row on one logger = one breach (same rule as FactExcursionEvent).
    Minutes per reading = time to the logger's next reading, at most 180."""
    g = good.sort_values(["DeviceID", "EventTimestampUTC"])
    nxt = g.groupby("DeviceID").EventTimestampUTC.shift(-1)
    prv = g.groupby("DeviceID").EventTimestampUTC.shift(1)
    mins = (nxt - g.EventTimestampUTC).dt.total_seconds() / 60
    mins = mins.fillna((g.EventTimestampUTC - prv).dt.total_seconds() / 60).fillna(0).clip(upper=ZONE_STEP_MIN)
    dev = np.maximum(g.TemperatureC - g.StorageMaxTempC, g.StorageMinTempC - g.TemperatureC).clip(lower=0)
    over = (g.RelativeHumidityPct - g.MaxHumidityPct).clip(lower=0)
    bad = (dev > 0) | (over > 0)
    run = (bad.ne(bad.groupby(g.DeviceID).shift(fill_value=False))
           | g.DeviceID.ne(g.DeviceID.shift())).cumsum()
    b = g.assign(mins=mins, dev=dev, over=over, run=run)[bad]
    out = b.groupby("run").agg(
        DeviceID=("DeviceID", "first"), StartTimeUTC=("EventTimestampUTC", "min"),
        LastBad=("EventTimestampUTC", "max"), LastMins=("mins", "last"),
        ReadingCount=("mins", "size"), DurationMinutes=("mins", "sum"),
        MaxTempDeviationC=("dev", "max"), MaxHumidityOverPct=("over", "max"),
        AssetType=("AssetType", "first")).reset_index(drop=True)
    out["EndTimeUTC"] = out.LastBad + pd.to_timedelta(out.LastMins, unit="min")
    return out.drop(columns=["LastBad", "LastMins"])


# ──────────────────────────────────────────────
# The checks
# ──────────────────────────────────────────────
def run_checks(data_dir=DEFAULT_DATA_DIR, wave="baseline", fail_on_error=True, cc_dir=None):
    """cc_dir: folder to check instead of data/cc/<wave> (the builder checks its temp folder)."""
    folder = cc_dir or os.path.join(data_dir, CC_SUBDIR, wave)
    inv = os.path.join(data_dir, INV_SUBDIR)
    results = []

    def add(name, severity, failed, detail="", total=None):
        failed = int(failed)
        results.append({
            "RunAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "Wave": wave, "CheckName": name,
            "Severity": severity, "Status": "INFO" if severity == "INFO" else ("PASS" if failed == 0 else severity),
            "FailedRows": failed, "FailedPct": round(100 * failed / total, 4) if total else 0, "Detail": detail})

    def finish():
        r = pd.DataFrame(results)
        for x in r.itertuples():
            print(f"  [{x.Status:5s}] {x.CheckName}" + (f"  ({x.FailedRows:,})" if x.FailedRows else "")
                  + (f"  {x.Detail}" if x.Detail else ""))
        mdir = os.path.join(data_dir, "exports")
        os.makedirs(mdir, exist_ok=True)
        mfile = os.path.join(mdir, METRICS_FILE_NAME)
        r.to_csv(mfile, mode="a", header=not os.path.exists(mfile), index=False)
        n = r.Status.value_counts()
        errors = int(n.get("ERROR", 0))
        print(f"  {wave}: {n.get('PASS', 0)} passed, {n.get('WARN', 0)} warnings, {errors} errors")
        if errors and fail_on_error:
            raise CcSourceCheckError(f"{wave}: {errors} source checks failed: "
                                     + "; ".join(r[r.Status == "ERROR"].CheckName))
        return r

    print(f"\n=== Check CC sources: {wave} ({folder}) ===")
    is_batch = wave != "baseline"
    need = [IOT_FILE, VEHICLE_FILE] + ([TEST_FILE, DIRTY_FILE] if is_batch else [])
    missing = [f for f in need if not os.path.exists(os.path.join(folder, f))]
    p03 = resolve_filepath(inv, wave, FILE_STEMS["03"])
    if p03 is None:
        missing.append(f"inv/{wave}/{FILE_STEMS['03']}")
    add("all files present", "ERROR", len(missing), ", ".join(missing))
    if missing:
        return finish()

    raw = read_iot(os.path.join(folder, IOT_FILE))
    lines = smart_read(p03)
    ship = lines.drop_duplicates("ShipmentID").set_index("ShipmentID")
    veh = pd.read_csv(os.path.join(folder, VEHICLE_FILE))
    n = len(raw)
    add("07 has the 30 expected columns in order", "ERROR", list(raw.columns) != IOT_COLUMNS)
    if list(raw.columns) != IOT_COLUMNS or n == 0:
        add("07 not empty", "ERROR", n == 0)
        return finish()

    # rows that must be rejected
    reason = reject_reasons(raw)
    counts = reason[reason != ""].value_counts()
    if is_batch:
        dirty = pd.read_csv(os.path.join(folder, DIRTY_FILE))
        want = dirty.groupby(["SensorReadingID", "Reason"]).size()
        got = pd.DataFrame({"SensorReadingID": raw.SensorReadingID, "Reason": reason})[reason != ""]
        got = got.groupby(["SensorReadingID", "Reason"]).size()
        diff = want.sub(got, fill_value=0).abs().sum()
        add("07 bad rows are exactly the ones listed in _dirty_rows.csv", "ERROR", diff,
            f"{len(dirty):,} listed: {counts.to_dict()}")
    else:
        add("07 has no bad rows", "ERROR", counts.sum(), str(counts.to_dict() or ""), n)

    d = typed(raw[reason == ""])
    zone, trk = d[d.AssetType == "WarehouseZone"], d[d.AssetType == "Shipment"]
    lo, hi = (pd.Timestamp(x) for x in WAVE_WINDOWS[wave])
    add("07 AssetType is WarehouseZone or Shipment", "ERROR", len(d) - len(zone) - len(trk), total=n)

    # zone loggers
    add(f"zones: {ZONE_LOGGERS} loggers", "ERROR", zone.DeviceID.nunique() != ZONE_LOGGERS, str(zone.DeviceID.nunique()))
    add("zones: warehouse and zone filled, no shipment", "ERROR",
        ((zone.WarehouseID == "") | (zone.StorageZoneID == "") | (zone.ShipmentID != "")).sum(), total=len(zone))
    add("zones: readings inside the wave", "ERROR",
        (~zone.EventTimestampUTC.between(lo, hi, inclusive="left")).sum(), total=len(zone))
    slot = (zone.EventTimestampUTC - lo).dt.total_seconds() / 60 % ZONE_STEP_MIN
    add("zones: every reading on the 3-hour grid", "ERROR", (slot != 0).sum(), total=len(zone))
    expected = int((hi - lo).total_seconds() / 60 / ZONE_STEP_MIN) * ZONE_LOGGERS
    lost_zone = int((raw[reason != ""].query("StorageZoneID != ''").loc[
        lambda x: reason[x.index] != "DUPLICATE_READING"]).shape[0])
    add("zones: no reading missing (good + rejected = expected)", "ERROR",
        abs(expected - len(zone) - lost_zone), f"{len(zone):,} good + {lost_zone:,} rejected = {expected:,}")

    # trucks
    s = trk.groupby("ShipmentID").agg(dev=("DeviceID", "nunique"), device=("DeviceID", "first"),
                                      first=("EventTimestampUTC", "min"), last=("EventTimestampUTC", "max"),
                                      cold=("StorageMaxTempC", "max"), sscc=("SSCC18", "first"))
    known = s.index.isin(ship.index)
    add("trucks: every shipment exists in 03 of this wave", "ERROR", (~known).sum(), f"{len(s):,} shipments")
    s = s[known].join(ship[["DispatchDate", "ActualDeliveryDate", "ColdChainRequiredFlag", "SSCC18"]])
    add("trucks: one logger per shipment", "ERROR",
        (s.dev != 1).sum() + s.device.duplicated().sum() + (trk.groupby("DeviceID").ShipmentID.nunique() != 1).sum())
    add("trucks: no warehouse or zone on the row", "ERROR",
        ((trk.WarehouseID != "") | (trk.StorageZoneID != "")).sum(), total=len(trk))
    disp, act = pd.to_datetime(s.DispatchDate), pd.to_datetime(s.ActualDeliveryDate)
    add("trucks: first reading at dispatch", "ERROR", (s["first"] != disp).sum())
    # baseline stops at the end of 2025, so 2 late trips are cut short there
    add("trucks: last reading at delivery", "ERROR" if is_batch else "WARN", (s["last"] != act).sum())
    is_cold = s.ColdChainRequiredFlag.astype(str).str.upper().isin(["Y", "1", "TRUE"])
    add("trucks: cold shipments use the 2-8 C limit", "ERROR", (is_cold != (s.cold == 8)).sum())
    add("trucks: pallet label (SSCC18) equals 03", "ERROR",
        (s.sscc.str.lstrip("0") != s.SSCC18.astype(str).str.lstrip("0")).sum())
    no_logger = len(ship) - len(s)
    add("trucks: shipments without a logger", "ERROR" if is_batch else "INFO", no_logger,
        "" if is_batch else "dispatched after 31/12/2025, reported as 'no logger'")

    # values and flags
    add("logger + time unique", "ERROR", d.duplicated(["DeviceID", "EventTimestampUTC"]).sum(), total=n)
    pairs = set(zip(d.StorageMinTempC, d.StorageMaxTempC, d.MaxHumidityPct))
    add("limits are 15-25 C / 65% or 2-8 C / 75%", "ERROR", len(pairs - {(15, 25, 65), (2, 8, 75)}))
    t = (d.TemperatureC < d.StorageMinTempC) | (d.TemperatureC > d.StorageMaxTempC)
    h = d.RelativeHumidityPct > d.MaxHumidityPct
    k = d.ShockG > SHOCK_LIMIT_G
    for col, calc in (("TemperatureBreachFlag", t), ("HumidityBreachFlag", h), ("ThresholdBreachFlag", t | h | k)):
        add(f"{col} is Y/N and agrees with the values", "ERROR",
            (d[col] != np.where(calc, "Y", "N")).sum(), total=n)
    lat = (d.IngestionTimestampUTC - d.EventTimestampUTC).dt.total_seconds()
    add("latency = ingestion - event, never negative", "ERROR",
        ((lat != d.DataLatencySeconds) | (lat < 0)).sum(), total=n)

    # vehicles
    add("vehicles: one row per shipment in 03", "ERROR",
        len(set(veh.ShipmentID) ^ set(ship.index)) + veh.ShipmentID.duplicated().sum(), f"{len(veh):,} shipments")
    want_v = [vehicle_id(a, b) for a, b in zip(veh.ShipmentID, veh.ShipmentID.map(ship.CarrierID))]
    add("vehicles: follow the fixed rule", "ERROR", (veh.VehicleID != want_v).sum())
    add("vehicles: at most 20, 4 per carrier", "ERROR",
        max(0, veh.VehicleID.nunique() - 20) + (veh.groupby("CarrierID").VehicleID.nunique() > 4).sum(),
        f"{veh.VehicleID.nunique()} vehicles")

    # breaches
    br = find_breaches(d)
    if is_batch:
        ids = pd.to_numeric(raw.SensorReadingID.str.split("-").str[-1])
        uniq = ids[~raw.SensorReadingID.duplicated()]
        add("07 is in arrival order", "ERROR", (uniq.diff().dropna() <= 0).sum(), total=n)
        prev = max(int(pd.read_csv(os.path.join(data_dir, CC_SUBDIR, w, IOT_FILE), usecols=["SensorReadingID"])
                       .SensorReadingID.str.split("-").str[-1].astype(int).max())
                   for w in WAVES[:WAVES.index(wave)])
        add("reading IDs do not overlap earlier waves", "ERROR", ids.min() <= prev, f"start at {ids.min():,}")
        tb = pd.read_csv(os.path.join(folder, TEST_FILE), parse_dates=["StartTimeUTC", "EndTimeUTC"])
        m = tb.merge(br, on=["DeviceID", "StartTimeUTC", "EndTimeUTC", "ReadingCount", "DurationMinutes"], how="left",
                     suffixes=("", "_found"))
        add("test breaches: each one is found in 07 with the listed times", "ERROR",
            m.MaxTempDeviationC.isna().sum(), f"{len(tb)} listed")
        add("trucks: every breach is a listed test breach", "ERROR",
            (~br[br.AssetType == "Shipment"].DeviceID.isin(tb.DeviceID)).sum())
        add("test breaches in trucks / zones", "INFO", 0, str(tb.AssetType.value_counts().to_dict()))
    zb = br[br.AssetType == "WarehouseZone"]
    add("rows", "INFO", 0, f"{n:,} = {len(zone):,} zone + {len(trk):,} truck + {int((reason != '').sum()):,} bad")
    add("breaches in zones / trucks", "INFO", 0, f"{len(zb):,} / {len(br) - len(zb):,}")
    add("zone temperature breach rate", "INFO", 0, f"{100 * t[zone.index].mean():.2f}% of readings")
    add("shock alerts", "INFO", 0, f"{int(k.sum()):,}")
    return finish()


if __name__ == "__main__":
    base = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DATA_DIR
    which = sys.argv[2] if len(sys.argv) > 2 else "all"
    failed = 0
    for w in (WAVES if which == "all" else [which]):
        res = run_checks(base, w, fail_on_error=False)
        failed += int((res.Status == "ERROR").sum())
    print(f"\nRESULT: {'PASS' if failed == 0 else 'FAIL'} ({failed} errors)")
    sys.exit(1 if failed else 0)
