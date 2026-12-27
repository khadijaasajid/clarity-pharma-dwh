"""
Phase 3 (CC) - Step 1: build the cold chain source files
========================================================
dag_00's batch_1 / batch_2 sensor files cannot be used for a cold chain mart:
event times are random (a zone logger no longer reads every 3 hours), truck
readings point to random shipments, and flags are 1/0 instead of Y/N.

This script writes a separate source tree and NEVER changes dag_00's files:

    data/cc/baseline/  07 copied as it is, + _shipment_vehicle.csv
    data/cc/batch_1/   07 rebuilt, + _shipment_vehicle.csv, _test_breaches.csv, _dirty_rows.csv
    data/cc/batch_2/   same

It never overwrites: a wave whose folder already exists is skipped. A new wave
is written to a temporary folder and only gets its real name after every check
in cc_source_checks.py has passed.

How batch_1 / batch_2 are rebuilt (same rules the baseline file follows):
  * 24 zone loggers read every 3 hours for the whole wave.
  * Every shipment in data/inv/<wave>/03 gets its own logger, reading from
    dispatch to delivery: every 30 minutes for trips up to 4 days, every 60
    minutes for longer ones. The position moves in a line to the warehouse.
  * Temperature, humidity, shock, door, signal, quality and latency are drawn
    from real baseline readings of the same kind of logger, one whole reading
    at a time. So normal behaviour and the rare natural breaches stay realistic.
  * Rows are in arrival order (ingestion time), because dag_07 streams them.
  * TEST BREACHES: a few made-up breaches are added, because baseline has none
    in trucks. Each one is listed in _test_breaches.csv.
  * BAD ROWS: about 1.5% of rows are broken on purpose, so the stream has
    something to reject. Each one is listed in _dirty_rows.csv.

Vehicles: no file has a vehicle ID, so a fleet of 20 is made up (4 per carrier).
A fixed rule on the ShipmentID picks the vehicle: see vehicle_id().

The result is the same on every run (fixed random seed).

    python build_cc_sources.py /opt/airflow/data           # all waves
    python build_cc_sources.py /opt/airflow/data batch_1   # one wave
"""

import os
import shutil
import sys
from datetime import datetime

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cc_source_checks import (  # noqa: E402
    CC_SUBDIR, DEFAULT_DATA_DIR, DIRTY_FILE, INV_SUBDIR, IOT_COLUMNS, IOT_FILE, SHOCK_LIMIT_G,
    TEST_FILE, VEHICLE_FILE, WAVE_WINDOWS, ZONE_STEP_MIN, read_iot, run_checks, typed, vehicle_id,
)
from inv_source_checks import FILE_STEMS, WAVES, resolve_filepath, smart_read  # noqa: E402

SEED = 3026
TIME_FMT = "%Y-%m-%dT%H:%M:%SZ"
VEHICLE_TYPE = {"Road": "Dry van truck", "Refrigerated road": "Reefer truck", "Air": "Air cargo container"}
# share of rows broken on purpose, by kind (about 1.5% together)
DIRTY_SHARE = {"NULL_DEVICE_ID": 0.005, "TEMP_NOT_A_NUMBER": 0.005,
               "TEMP_IMPOSSIBLE": 0.0025, "DUPLICATE_READING": 0.0025}
# columns drawn together from one real baseline reading
DRAWN = ["TemperatureC", "RelativeHumidityPct", "ShockG", "SignalStrengthDbm", "DoorOpenFlag",
         "ReadingQuality", "DataLatencySeconds"]

# The test breaches. when = how far into the wave (0 to 1), so new ones keep
# appearing while the file is streamed. peak = furthest point outside the limit
# (degrees C, or % humidity). readings: zones read every 3 h, trucks every 30-60 min.
TEST_BREACHES = {
    "batch_1": [
        dict(on="truck", cold=False, mode="Road", kind="hot", peak=4.5, hours=5, when=0.12,
             story="Van heater stuck on"),
        dict(on="zone", cold=False, kind="hot", peak=4.0, hours=15, when=0.35,
             story="Air conditioning failed"),
        dict(on="truck", cold=True, mode="Refrigerated road", kind="hot", peak=5.5, hours=6, when=0.55,
             story="Reefer unit failed"),
        dict(on="zone", cold=True, kind="hot", peak=3.5, hours=12, when=0.75, door=True,
             story="Cold room door left open"),
        dict(on="truck", cold=False, mode="Air", kind="humid", peak=12.0, hours=4, when=0.90,
             story="Rain got into the container"),
    ],
    "batch_2": [
        dict(on="zone", cold=False, kind="humid", peak=12.0, hours=15, when=0.10,
             story="Roof leak"),
        dict(on="truck", cold=True, mode="Refrigerated road", kind="hot", peak=6.5, hours=8, when=0.25,
             story="Reefer unit failed"),
        dict(on="truck", cold=False, mode="Road", kind="hot", peak=5.5, hours=6, when=0.40,
             story="Truck parked in the sun"),
        dict(on="zone", cold=True, kind="cold", peak=2.5, hours=12, when=0.55,
             story="Cooling unit stuck on (freezing risk)"),
        dict(on="truck", cold=False, mode="Air", kind="hot", peak=5.0, hours=4, when=0.70,
             story="Container left on the tarmac"),
        dict(on="truck", cold=False, mode="Road", kind="cold", peak=4.0, hours=6, when=0.90,
             story="Unheated van on a cold night"),
    ],
}


class CcBuildError(Exception):
    """Raised when a wave cannot be built. Nothing appears under data/cc/<wave> then."""


# ──────────────────────────────────────────────
# Inputs
# ──────────────────────────────────────────────
def read_shipments(data_dir, wave):
    p = resolve_filepath(os.path.join(data_dir, INV_SUBDIR), wave, FILE_STEMS["03"])
    if p is None:
        raise CcBuildError(f"data/inv/{wave}/{FILE_STEMS['03']} is missing: run build_inv_sources.py first")
    s = smart_read(p).drop_duplicates("ShipmentID").reset_index(drop=True)
    s["start"], s["end"] = pd.to_datetime(s.DispatchDate), pd.to_datetime(s.ActualDeliveryDate)
    s["cold"] = s.ColdChainRequiredFlag.astype(str).str.upper().isin(["Y", "1", "TRUE"])
    s["VehicleID"] = [vehicle_id(a, b) for a, b in zip(s.ShipmentID, s.CarrierID)]
    if (s.end <= s.start).any():
        raise CcBuildError(f"{wave}: {(s.end <= s.start).sum()} shipments are delivered on or before dispatch")
    return s


def vehicle_table(ships):
    v = ships[["ShipmentID", "VehicleID", "CarrierID", "CarrierName", "TransportMode"]].copy()
    v["VehicleType"] = v.TransportMode.map(VEHICLE_TYPE)
    if v.VehicleType.isna().any():
        raise CcBuildError(f"unknown transport mode: {set(v.TransportMode[v.VehicleType.isna()])}")
    return v


def trip_part(position):
    """First 10%, middle, last 10% of a trip: doors open mostly while loading and unloading."""
    return np.select([position < 0.1, position > 0.9], ["start", "end"], "middle")


# ──────────────────────────────────────────────
# Zone loggers
# ──────────────────────────────────────────────
def build_zones(base, wave, rng):
    lo, hi = (pd.Timestamp(x) for x in WAVE_WINDOWS[wave])
    times = pd.date_range(lo, hi, freq=f"{ZONE_STEP_MIN}min", inclusive="left")
    base_start = pd.Timestamp(WAVE_WINDOWS["baseline"][0])
    parts = []
    for dev, g in base[base.AssetType == "WarehouseZone"].groupby("DeviceID"):
        out = g[DRAWN].iloc[rng.integers(len(g), size=len(times))].reset_index(drop=True)
        first, last = g.iloc[0], g.iloc[-1]
        for c in ("DeviceID", "DeviceType", "AssetType", "ShipmentID", "SSCC18", "WarehouseID", "StorageZoneID",
                  "Latitude", "Longitude", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct", "SourceStream"):
            out[c] = first[c]
        out["EventTimestampUTC"] = times
        # the counter and the battery carry on from where the logger was
        step = (times - base_start) // pd.Timedelta(minutes=ZONE_STEP_MIN) + 1
        out["EventSequenceNumber"] = step
        drain = (first.BatteryLevelPct - last.BatteryLevelPct) / (last.EventSequenceNumber - 1)
        out["BatteryLevelPct"] = (first.BatteryLevelPct - drain * (step - 1)).to_numpy().round(1)
        parts.append(out)
    return pd.concat(parts, ignore_index=True)


# ──────────────────────────────────────────────
# Truck loggers
# ──────────────────────────────────────────────
def build_trucks(base, ships, rng):
    b = base[base.AssetType == "Shipment"].copy()
    b["cold"] = b.StorageMaxTempC == 8
    n_in_trip = b.groupby("DeviceID").EventSequenceNumber.transform("max")
    b["part"] = trip_part((b.EventSequenceNumber - 1) / (n_in_trip - 1))
    pools = {k: g[DRAWN].reset_index(drop=True) for k, g in b.groupby(["cold", "part"])}
    limits = {c: g[["StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"]].iloc[0] for c, g in b.groupby("cold")}
    fixed = b.iloc[0][["DeviceType", "AssetType", "SourceStream"]]
    starts = b[b.EventSequenceNumber == 1][["Latitude", "Longitude"]].astype(float).to_numpy()
    battery = b[b.EventSequenceNumber == 1].BatteryLevelPct.to_numpy()
    wh = base[base.AssetType == "WarehouseZone"].drop_duplicates("WarehouseID").set_index("WarehouseID")

    parts = []
    for s in ships.itertuples():
        hours = (s.end - s.start) / pd.Timedelta(hours=1)
        times = pd.date_range(s.start, s.end, freq="30min" if hours <= 96 else "60min")
        pos = np.linspace(0, 1, len(times))
        part = trip_part(pos)
        out = pd.DataFrame(index=range(len(times)), columns=DRAWN, dtype=object)
        for p in ("start", "middle", "end"):
            rows = np.flatnonzero(part == p)
            pool = pools[(s.cold, p)]
            out.iloc[rows] = pool.iloc[rng.integers(len(pool), size=len(rows))].to_numpy()
        for c in fixed.index:
            out[c] = fixed[c]
        for c in limits[s.cold].index:
            out[c] = limits[s.cold][c]
        out["DeviceID"] = "IOT-TRN-" + s.ShipmentID.rsplit("-", 1)[-1]
        out["ShipmentID"] = s.ShipmentID
        out["SSCC18"] = str(s.SSCC18).zfill(18)
        out["WarehouseID"] = out["StorageZoneID"] = ""
        out["EventTimestampUTC"] = times
        out["EventSequenceNumber"] = np.arange(1, len(times) + 1)
        origin = starts[rng.integers(len(starts))]
        dest = wh.loc[s.DestinationWarehouseID, ["Latitude", "Longitude"]].astype(float).to_numpy()
        path = origin + pos[:, None] * (dest - origin) + rng.normal(0, 0.008, size=(len(times), 2))
        out["Latitude"], out["Longitude"] = [[f"{v:.6f}" for v in path[:, i]] for i in (0, 1)]
        out["BatteryLevelPct"] = (rng.choice(battery) - 0.7 * (times - s.start) / pd.Timedelta(days=1)).to_numpy().round(1)
        parts.append(out)
    d = pd.concat(parts, ignore_index=True)
    for c in ("TemperatureC", "RelativeHumidityPct", "ShockG", "SignalStrengthDbm", "DataLatencySeconds"):
        d[c] = pd.to_numeric(d[c])
    return d


# ──────────────────────────────────────────────
# Test breaches
# ──────────────────────────────────────────────
def out_of_range(d):
    return ((d.TemperatureC < d.StorageMinTempC) | (d.TemperatureC > d.StorageMaxTempC)
            | (d.RelativeHumidityPct > d.MaxHumidityPct))


def pick_window(d, device, around, n):
    """Row labels of n readings of one logger near a time. The readings just before
    and after must be in range, so the test breach never merges with a natural one."""
    g = d[d.DeviceID == device].sort_values("EventTimestampUTC")
    bad = out_of_range(g).to_numpy()
    mid = int(np.abs(g.EventTimestampUTC - around).argmin()) - n // 2
    for i in sorted(range(1, len(g) - n), key=lambda i: abs(i - mid)):
        if not bad[i - 1] and not bad[i + n]:
            return g.index[i:i + n]
    raise CcBuildError(f"no room for a test breach on {device}")


def add_test_breaches(d, wave, ships, stock):
    """Changes the readings of the chosen loggers and returns the list of test breaches."""
    lo, hi = (pd.Timestamp(x) for x in WAVE_WINDOWS[wave])
    loggers = d[d.AssetType == "WarehouseZone"].drop_duplicates("DeviceID")
    used, listed, touched = set(), [], []
    for i, t in enumerate(TEST_BREACHES[wave], start=1):
        target = lo + t["when"] * (hi - lo)
        ship = None
        if t["on"] == "truck":
            c = ships[(ships.cold == t["cold"]) & (ships.TransportMode == t["mode"])
                      & (ships.end - ships.start >= pd.Timedelta(hours=max(24, 2 * t["hours"])))
                      & ~ships.VehicleID.isin(used)]
            fresh = c[~c.CarrierID.isin(used)]         # another carrier each time, if there is one
            c = fresh if len(fresh) else c
            if c.empty:
                raise CcBuildError(f"{wave}: no shipment fits test breach {i} ({t['story']})")
            ship = c.loc[(c.start - target).abs().sort_values(kind="stable").index[0]]
            used |= {ship.VehicleID, ship.CarrierID}
            device = "IOT-TRN-" + ship.ShipmentID.rsplit("-", 1)[-1]
            around, step = ship.start + (ship.end - ship.start) / 2, None
        else:
            # a zone that really holds stock that day, so 'value at risk' has something to show
            z = loggers[(loggers.StorageMaxTempC == 8) == t["cold"]]
            c = stock[stock.StorageZoneID.isin(z.StorageZoneID) & ~stock.StorageZoneID.isin(used)]
            if c.empty:
                raise CcBuildError(f"{wave}: no stocked zone fits test breach {i} ({t['story']})")
            gap = (c.day - target).abs()
            best = c[gap == gap.min()].groupby("StorageZoneID").packs.sum().idxmax()
            used.add(best)
            device = z.set_index("StorageZoneID").DeviceID[best]
            around = c.day[(c.StorageZoneID == best) & (gap == gap.min())].iloc[0] + pd.Timedelta(hours=12)
        seq = d[d.DeviceID == device].EventTimestampUTC.sort_values()
        step = int((seq.iloc[1] - seq.iloc[0]).total_seconds() / 60)
        n = max(2, round(t["hours"] * 60 / step))
        rows = pick_window(d, device, around, n)

        # rises to the peak and comes back
        shape = np.sin(np.pi * (np.arange(n) + 0.5) / n)
        off = 0.3 + (t["peak"] - 0.3) * shape / shape.max()
        low, high, wet = (d.at[rows[0], c] for c in ("StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"))
        if t["kind"] == "hot":
            d.loc[rows, "TemperatureC"] = (high + off).round(2)
        elif t["kind"] == "cold":
            d.loc[rows, "TemperatureC"] = (low - off).round(2)
        if t["kind"] == "humid":
            d.loc[rows, "RelativeHumidityPct"] = (wet + off).round(2)
            # keep the temperature normal so it stays a pure humidity breach
            d.loc[rows, "TemperatureC"] = d.loc[rows, "TemperatureC"].clip(low + 0.5, high - 0.5)
        else:
            d.loc[rows, "RelativeHumidityPct"] = d.loc[rows, "RelativeHumidityPct"].clip(upper=wet - 1)
        if t.get("door"):
            d.loc[rows, "DoorOpenFlag"] = "Y"
        touched.extend(rows)
        first, last = d.loc[rows[0]], d.loc[rows[-1]]
        listed.append({
            "TestBreachID": f"TEST-{wave[-1]}-{i:02d}", "Wave": wave, "Story": t["story"],
            "AssetType": first.AssetType, "DeviceID": device,
            "ShipmentID": ship.ShipmentID if ship is not None else "",
            "VehicleID": ship.VehicleID if ship is not None else "",
            "CarrierID": ship.CarrierID if ship is not None else "",
            "WarehouseID": first.WarehouseID, "StorageZoneID": first.StorageZoneID,
            "BreachType": "Humidity" if t["kind"] == "humid" else "Temperature",
            "Side": {"hot": "Above max", "cold": "Below min", "humid": "Above max"}[t["kind"]],
            "StartTimeUTC": first.EventTimestampUTC,
            "EndTimeUTC": last.EventTimestampUTC + pd.Timedelta(minutes=step),
            "ReadingCount": n, "DurationMinutes": n * step,
            "PeakOutsideLimit": round(float(off.max()), 2),
            "PeakUnit": "% humidity" if t["kind"] == "humid" else "C"})
    return pd.DataFrame(listed), pd.Index(touched)


# ──────────────────────────────────────────────
# Flags, order, IDs, bad rows
# ──────────────────────────────────────────────
def set_flags(d):
    dev = np.maximum(d.TemperatureC - d.StorageMaxTempC, d.StorageMinTempC - d.TemperatureC)
    t, h, k = dev > 0, d.RelativeHumidityPct > d.MaxHumidityPct, d.ShockG > SHOCK_LIMIT_G
    d["TemperatureBreachFlag"] = np.where(t, "Y", "N")
    d["HumidityBreachFlag"] = np.where(h, "Y", "N")
    d["ThresholdBreachFlag"] = np.where(t | h | k, "Y", "N")
    # same cut-offs as baseline: 3 C outside the limit, or a shock of 3.5 g, is critical
    d["AlertSeverity"] = np.select([(dev >= 3) | (d.ShockG >= 3.5), t | h | k], ["Critical", "Warning"], "Normal")
    d["LateArrivalFlag"] = np.where(d.DataLatencySeconds > 300, "Y", "N")
    d["IngestionTimestampUTC"] = d.EventTimestampUTC + pd.to_timedelta(d.DataLatencySeconds, unit="s")


def break_rows(d, keep, rng):
    """Breaks about 1.5% of the rows. Never a test breach, its neighbours, or the first
    or last reading of a trip, so those can still be checked exactly."""
    n = {k: round(len(d) * share) for k, share in DIRTY_SHARE.items()}
    free = d.index[~d.index.isin(keep)]
    pick = pd.Index(rng.choice(free, size=sum(n.values()), replace=False))
    out, listed, at = d.copy(), [], 0
    out["TemperatureC"] = out.TemperatureC.map("{:.2f}".format).astype(object)
    copies = None
    for kind, k in n.items():
        rows, at = pick[at:at + k], at + k
        if kind == "NULL_DEVICE_ID":
            out.loc[rows, "DeviceID"] = ""
        elif kind == "TEMP_NOT_A_NUMBER":
            out.loc[rows, "TemperatureC"] = "ERR_NAN"
        elif kind == "TEMP_IMPOSSIBLE":
            out.loc[rows, "TemperatureC"] = rng.choice(["999.00", "-99.00"], size=k)
        else:                                   # the logger sent the same message twice
            copies = out.loc[rows]
        listed.append(pd.DataFrame({"SensorReadingID": d.loc[rows, "SensorReadingID"], "Reason": kind}))
    copies = copies.set_axis(copies.index + rng.integers(1, 200, size=len(copies)) + 0.5)
    out = pd.concat([out, copies]).sort_index(kind="stable").reset_index(drop=True)
    return out, pd.concat(listed).sort_values("SensorReadingID")


# ──────────────────────────────────────────────
# One wave
# ──────────────────────────────────────────────
def build_wave(data_dir=DEFAULT_DATA_DIR, wave="batch_1"):
    cc = os.path.join(data_dir, CC_SUBDIR)
    out_dir = os.path.join(cc, wave)
    print(f"\n=== Build CC sources: {wave} -> {out_dir} ===")
    if os.path.exists(out_dir):
        print(f"  {out_dir} already exists: skipped (never overwritten).")
        return "skipped"
    source = os.path.join(data_dir, "baseline", IOT_FILE)
    if not os.path.exists(source):
        raise CcBuildError(f"{source} is missing")
    ships = read_shipments(data_dir, wave)
    prev = WAVES[:WAVES.index(wave)]
    for w in prev:
        if not os.path.isdir(os.path.join(cc, w)):
            raise CcBuildError(f"build {w} before {wave} (reading IDs carry on)")

    tmp = os.path.join(cc, f"_tmp_{wave}_{datetime.now():%Y%m%d%H%M%S}")
    os.makedirs(tmp)
    try:
        vehicle_table(ships).to_csv(os.path.join(tmp, VEHICLE_FILE), index=False)
        if wave == "baseline":
            shutil.copy2(source, tmp)
        else:
            build_batch(data_dir, wave, ships, source, prev, tmp)
        run_checks(data_dir, wave, fail_on_error=True, cc_dir=tmp)
    except Exception:
        shutil.rmtree(tmp)          # only this run's own temporary folder
        raise
    os.rename(tmp, out_dir)         # appears all at once, never half-written
    print(f"  wrote {out_dir}")
    return "built"


def build_batch(data_dir, wave, ships, source, prev, tmp):
    rng = np.random.default_rng(SEED + WAVES.index(wave))
    base = typed(read_iot(source))
    base["SignalStrengthDbm"] = pd.to_numeric(base.SignalStrengthDbm)
    d = pd.concat([build_zones(base, wave, rng), build_trucks(base, ships, rng)], ignore_index=True)

    stock = smart_read(resolve_filepath(os.path.join(data_dir, INV_SUBDIR), wave, FILE_STEMS["04"]))
    stock = stock[stock.ClosingQuantityPacks > 0]
    stock = pd.DataFrame({"StorageZoneID": stock.StorageZoneID, "day": pd.to_datetime(stock.SnapshotDate),
                          "packs": stock.ClosingQuantityPacks})
    tests, touched = add_test_breaches(d, wave, ships, stock)
    set_flags(d)

    # rows that must stay clean
    d["is_test"] = d.index.isin(touched)
    d = d.sort_values(["DeviceID", "EventTimestampUTC"])
    g = d.groupby("DeviceID").is_test
    edge = ~d.duplicated("DeviceID") | ~d.duplicated("DeviceID", keep="last")
    d["keep"] = d.is_test | g.shift(1, fill_value=False) | g.shift(-1, fill_value=False) | edge

    # arrival order, then IDs that carry on from the last wave
    d = d.sort_values(["IngestionTimestampUTC", "EventTimestampUTC", "DeviceID"]).reset_index(drop=True)
    last = max(int(pd.read_csv(os.path.join(data_dir, CC_SUBDIR, w, IOT_FILE), usecols=["SensorReadingID"])
                   .SensorReadingID.str.split("-").str[-1].astype(int).max()) for w in prev)
    d["SensorReadingID"] = [f"IOTR-{last + 1 + i:010d}" for i in range(len(d))]

    out, dirty = break_rows(d, d.index[d.keep], rng)
    for c in ("EventTimestampUTC", "IngestionTimestampUTC"):
        out[c] = out[c].dt.strftime(TIME_FMT)
    for c in ("StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct", "SignalStrengthDbm", "DataLatencySeconds",
              "EventSequenceNumber"):
        out[c] = out[c].astype(int)
    out[IOT_COLUMNS].to_csv(os.path.join(tmp, IOT_FILE), index=False)
    dirty.to_csv(os.path.join(tmp, DIRTY_FILE), index=False)
    for c in ("StartTimeUTC", "EndTimeUTC"):
        tests[c] = tests[c].dt.strftime("%Y-%m-%d %H:%M:%S")
    tests.to_csv(os.path.join(tmp, TEST_FILE), index=False)
    print(tests[["TestBreachID", "Story", "VehicleID", "StorageZoneID", "StartTimeUTC", "DurationMinutes",
                 "PeakOutsideLimit"]].to_string(index=False))


if __name__ == "__main__":
    base_dir = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DATA_DIR
    todo = [sys.argv[2]] if len(sys.argv) > 2 else WAVES
    done = {w: build_wave(base_dir, w) for w in todo}
    print("\nRESULT: " + ", ".join(f"{w} {r}" for w, r in done.items()))
