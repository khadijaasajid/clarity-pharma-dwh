"""
DAG 10 - 360 degree inventory: the three marts joined (fact constellation)
==========================================================================
Bonus phase. Answers one question for every warehouse, medicine and day:
what should we do with this stock, and why?

    check_inputs ─► create_schema ─► load_warehouse_sales ─► load_inventory_360
                 ─► dq_checks ─► build_views ─► run_kpi_queries ─► export_csvs

How the marts are joined (warehouse + medicine + day):
  Sales       FactPharmacySales has no warehouse, but file 05 does (SourceWarehouseID).
              So the sales are added up again from staging, per warehouse, in
              FactWarehouseSales. dq_checks compares the total with FactPharmacySales.
  Hospitals   file 06 has no warehouse, so unmet demand is per medicine only.
  Stock       FactStockPosition (status, days left) and FactInventorySnapshot (lots, expiry).
  Supply      FactReplenishment: the last delivery of that medicine to that warehouse.
  Cold chain  each lot is followed back to its shipment (FactShipmentColdChain) and to
              the breaches in its storage zone while it was there (FactExcursionEvent).

New tables:
  DimAction           the 7 actions
  FactWarehouseSales  day x warehouse x medicine
  FactInventory360    day x warehouse x medicine: all four subjects and the action

The action is the first rule that fits:
  1 Check quality   some of the stock was out of its temperature or humidity range
  2 Move stock      it is short, and another warehouse has spare packs that fill at
                    least half of the gap. Spare = more than 90 days of stock. The
                    most urgent shortage picks first, and no pack is promised twice.
                    Stock that needs a quality check is never moved.
  3 Order now       stocked out or critical, and nobody has enough to spare
  4 Sell first      some packs expire within 90 days
  5 Order soon      below the reorder point
  6 Stop ordering   more than 90 days of stock
  7 No action
Urgency: 1 = check quality, stocked out or critical; 2 = expiring or below the
reorder point; 3 = overstock; 4 = no action.

Run it at any time after dag_06 and dag_09, also while sensor data is still
streaming. Cold chain may be months behind the stock. Then a lot without any
readings counts as "no data", never as "in range". Run it again later and the
rows fill in.

Safety (project rule: never wipe data): CREATE TABLE IF NOT EXISTS, inserts of new
keys and UPDATEs of rows whose numbers changed. No DROP, TRUNCATE, DELETE or table
replace. Running it again without new data changes 0 rows.

Trigger by hand or from another DAG, no config needed. Logs, in PostgreSQL and
data/exports: c360_transform_metrics, c360_dwh_check_metrics,
c360_query_performance_log (same layout as the cc_ ones).
Files for Power BI: data/exports/c360/. Close Power BI and Excel before a run.
"""

import os
import sys
import time
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dag_08_cc_transform import DATA_DIR, LINEAGE, Checks as BaseChecks, duck, in_transaction, one, save_log, staging  # noqa: E402

EXPORT_DIR = os.path.join(DATA_DIR, "exports", "c360")
USD_TO_PKR = 280          # same rate as Phase 1
SALES_DAYS = 90           # sales are looked at over the last 90 days
EXPIRY_DAYS = 90
MIN_SHARE_OF_GAP = 0.5    # a transfer must fill at least half of the gap

ACTIONS = [(1, "Check quality"), (2, "Move stock"), (3, "Order now"), (4, "Sell first"),
           (5, "Order soon"), (6, "Stop ordering"), (7, "No action")]

DDL = [
    "CREATE TABLE IF NOT EXISTS DimAction (ActionSK INTEGER PRIMARY KEY, ActionName VARCHAR NOT NULL)",
    f"""CREATE TABLE IF NOT EXISTS FactWarehouseSales (
        SaleDateSK INTEGER, WarehouseSK INTEGER, MedicineSK INTEGER,
        SaleLines INTEGER, QuantitySoldPacks INTEGER, NetSalesPKR DECIMAL(16,2),
        SaleDate DATE NOT NULL, WarehouseID VARCHAR NOT NULL, MedicineID VARCHAR NOT NULL, {LINEAGE})""",
    f"""CREATE TABLE IF NOT EXISTS FactInventory360 (
        SnapshotDateSK INTEGER, WarehouseSK INTEGER, MedicineSK INTEGER, StockStatusSK INTEGER,
        ActionSK INTEGER, TransferFromWarehouseSK INTEGER,
        AvailableQuantityPacks INTEGER, AvgDailyDemandPacks DECIMAL(10,2), DaysOfCover DECIMAL(10,1),
        ShortfallQuantityPacks INTEGER, ExcessQuantityPacks INTEGER, InventoryValuePKR DECIMAL(16,2),
        ExcessValuePKR DECIMAL(16,2), StockoutRiskFlag SMALLINT,
        PacksSold90d INTEGER, NetSales90dPKR DECIMAL(16,2), HospitalUnmetPct DECIMAL(5,1),
        LotCount INTEGER, PacksExpiring90d INTEGER, DaysToFirstExpiry INTEGER,
        LastDeliveryDate DATE, LastDeliveryDelayDays INTEGER, LastDeliveryOTIFFlag SMALLINT,
        PacksOnTheWay INTEGER,
        LotsWithTempData INTEGER, LotsOutOfRange INTEGER, PacksOutOfRange INTEGER, ValueOutOfRangePKR DECIMAL(16,2),
        MinutesOutOfRange INTEGER, OnlyTestBreachFlag SMALLINT,
        TransferPacks INTEGER, UrgencyLevel SMALLINT, PriorityRank INTEGER,
        SnapshotDate DATE NOT NULL, WarehouseID VARCHAR NOT NULL, MedicineID VARCHAR NOT NULL,
        {LINEAGE}, UpdatedAt TIMESTAMP)""",
]
UNIQUE = {"ux_360_sales": "FactWarehouseSales (SaleDate, WarehouseID, MedicineID)",
          "ux_360_position": "FactInventory360 (SnapshotDate, WarehouseID, MedicineID)"}
KEYS = {"FactWarehouseSales": ("SaleDate", "SaleDateSK"), "FactInventory360": ("SnapshotDate", "SnapshotDateSK")}
NOT_COMPARED = {"SourceBatch", "LoadRunID", "LoadedAt", "UpdatedAt"}    # a day always stays in its own wave

NEEDED = {"dag_02": ["DimDate", "DimMedicine", "FactPharmacySales", "FactHospitalDemand"],
          "dag_06": ["DimWarehouse", "DimStockStatus", "FactStockPosition", "FactInventorySnapshot", "FactReplenishment"],
          "dag_08": ["FactHourlyThermalExposure", "FactExcursionEvent", "FactShipmentColdChain"]}


# ══════════════════════════════════════════════
# Helpers
# ══════════════════════════════════════════════
class Checks(BaseChecks):
    """dag_08's checks, logged to our own table."""
    def finish(self):
        save_log("c360_dwh_check_metrics", self.rows)
        fails = [r for r in self.rows if r["Status"] == "FAIL"]
        print(f"\n--- {self.stage}: {len(self.rows) - len(fails)} ok, {len(fails)} errors ---")
        if fails:
            raise AirflowException(f"{len(fails)} checks failed in {self.stage}:\n" + "\n".join(
                f"  {r['Object']}: {r['CheckName']} ({r['FailedRows']}) {r['Detail']}" for r in fails))


def upsert(con, context, table, source, t0):
    """Add the rows of `source` that are new, update the ones whose numbers changed."""
    day = KEYS[table][0]
    cols = [r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()]
    # same column types as the table, so that rounding never looks like a change
    con.execute(f"CREATE TEMP TABLE _new AS SELECT * FROM {table} LIMIT 0")
    con.execute(f"INSERT INTO _new BY NAME SELECT * FROM {source}")
    match = f"t.{day} = n.{day} AND t.WarehouseID = n.WarehouseID AND t.MedicineID = n.MedicineID"
    compare = [c for c in cols if c not in NOT_COMPARED and c not in (day, "WarehouseID", "MedicineID")]
    changed = " OR ".join(f"t.{c} IS DISTINCT FROM n.{c}" for c in compare)
    total = one(con, "SELECT COUNT(*) FROM _new")
    # found first and updated after: one statement for both is 50 times slower in DuckDB 0.10.0
    con.execute(f"CREATE TEMP TABLE _changed AS SELECT n.* FROM {table} t JOIN _new n ON {match} WHERE {changed}")
    updated = one(con, "SELECT COUNT(*) FROM _changed")
    before = one(con, f"SELECT COUNT(*) FROM {table}")
    stamp = ", UpdatedAt = now()::TIMESTAMP" if "UpdatedAt" in cols else ""
    in_transaction(
        con,
        f"UPDATE {table} AS t SET {', '.join(f'{c} = n.{c}' for c in compare)}{stamp} FROM _changed n WHERE {match}",
        f"INSERT INTO {table} SELECT n.* FROM _new n WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE {match})")
    added = one(con, f"SELECT COUNT(*) FROM {table}") - before
    note = f"{updated:,} rows updated"
    print(f"{table}: {added:,} new rows, {note}, {total - added - updated:,} unchanged, {time.time() - t0:.1f}s")
    save_log("c360_transform_metrics", [{
        "RunID": context["run_id"], "Wave": "all", "Object": table, "RowsIn": total, "RowsInserted": added,
        "RowsAlreadyLoaded": total - added, "LoadTimeSec": round(time.time() - t0, 2), "Note": note,
        "MeasuredAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}])


# MedicineSK of the version that was valid on the day (days before the first version get the first one)
MED_VERSION = """
    SELECT MedicineID, MedicineSK, CASE WHEN ROW_NUMBER() OVER w = 1 THEN DATE '1900-01-01' ELSE ValidFrom END AS FromDay,
           COALESCE(LEAD(ValidFrom) OVER w, DATE '2999-01-01') AS ToDay
    FROM DimMedicine WHERE MedicineSK <> 0 WINDOW w AS (PARTITION BY MedicineID ORDER BY ValidFrom)"""


# ══════════════════════════════════════════════
# Task 1 and 2
# ══════════════════════════════════════════════
def check_inputs(**context):
    checks, con = Checks("dag10_check_inputs", context), duck(read_only=True)
    have = set(con.execute("SELECT table_name FROM information_schema.tables").df().table_name)
    for dag_id, tables in NEEDED.items():
        missing = [t for t in tables if t not in have]
        checks.add(dag_id, "its tables exist", len(missing), None, "ERROR", f"run {dag_id} first: {missing}" if missing else "")
        for t in tables:
            if t in have:
                checks.add(t, "has rows", one(con, f"SELECT COUNT(*) FROM {t}") == 0)
    if "FactStockPosition" in have and "DimDate" in have:
        stale = one(con, """SELECT COUNT(*) FROM FactStockPosition f LEFT JOIN DimDate d ON d.DateSK = f.SnapshotDateSK
                            WHERE d.FullDate IS DISTINCT FROM f.SnapshotDate""")
        checks.add("FactStockPosition", "date keys point at the right day", stale, None, "ERROR",
                   "dag_02 has run since: run dag_06 again" if stale else "")
    con.close()
    checks.finish()


def create_schema(**context):
    con = duck()
    for sql in DDL:
        con.execute(sql)
    for sk, name in ACTIONS:
        con.execute("INSERT INTO DimAction SELECT ?, ? WHERE NOT EXISTS (SELECT 1 FROM DimAction WHERE ActionSK = ?)", [sk, name, sk])
    have = {r[0] for r in con.execute("SELECT index_name FROM duckdb_indexes()").fetchall()}
    for name, target in UNIQUE.items():
        if name not in have:                     # IF NOT EXISTS fails in DuckDB 0.10.0
            con.execute(f"CREATE UNIQUE INDEX {name} ON {target}")
    con.close()


# ══════════════════════════════════════════════
# Task 3: sales per warehouse
# ══════════════════════════════════════════════
def load_warehouse_sales(**context):
    t0 = time.time()
    df = staging("""SELECT DISTINCT ON ("SalesTransactionID") "SalesDate", "SourceWarehouseID" AS "WarehouseID", "MedicineID",
                           "QuantitySoldPacks" AS packs, "NetSalesAmountUSD" AS usd
                    FROM pharmacy_sales ORDER BY "SalesTransactionID" """)
    # ISO dates first, then dd/mm/yyyy, as in dag_02
    iso = pd.to_datetime(df.SalesDate, format="ISO8601", errors="coerce")
    df["SaleDate"] = iso.fillna(pd.to_datetime(df.SalesDate.where(iso.isna()), format="%d/%m/%Y", errors="coerce"))
    bad = int(df[["SaleDate", "WarehouseID", "MedicineID"]].isna().any(axis=1).sum())
    print(f"{len(df):,} sales, {bad:,} without a date, warehouse or medicine (left out)")
    day = df.groupby(["SaleDate", "WarehouseID", "MedicineID"], as_index=False).agg(
        SaleLines=("packs", "size"), QuantitySoldPacks=("packs", "sum"), usd=("usd", "sum"))
    day["NetSalesPKR"] = (day.usd * USD_TO_PKR).round(2)
    day["SaleDate"] = day.SaleDate.dt.date
    con = duck()
    con.register("_day", day)
    con.execute(f"""CREATE TEMP TABLE _sales AS
        SELECT COALESCE(d.DateSK, 0) AS SaleDateSK, COALESCE(w.WarehouseSK, 0) AS WarehouseSK, COALESCE(m.MedicineSK, 0) AS MedicineSK,
               s.SaleLines, s.QuantitySoldPacks, s.NetSalesPKR, CAST(s.SaleDate AS DATE) AS SaleDate, s.WarehouseID, s.MedicineID,
               CASE WHEN year(s.SaleDate) < 2026 THEN 'baseline' WHEN month(s.SaleDate) <= 6 THEN 'batch_1' ELSE 'batch_2' END AS SourceBatch,
               '{context["run_id"]}' AS LoadRunID, now()::TIMESTAMP AS LoadedAt
        FROM _day s LEFT JOIN DimDate d ON d.FullDate = CAST(s.SaleDate AS DATE) AND d.DateSK <> 0
        LEFT JOIN DimWarehouse w ON w.WarehouseID = s.WarehouseID
        LEFT JOIN ({MED_VERSION}) m ON m.MedicineID = s.MedicineID AND s.SaleDate >= m.FromDay AND s.SaleDate < m.ToDay""")
    upsert(con, context, "FactWarehouseSales", "_sales", t0)
    con.close()


# ══════════════════════════════════════════════
# Task 4: the joined fact
# ══════════════════════════════════════════════
LOTS = """
    WITH stay AS (       -- when each lot came into its zone
        SELECT WarehouseLotID, StorageZoneSK, MIN(SnapshotDate) AS InZoneFrom FROM FactInventorySnapshot GROUP BY 1, 2
    ), zone_read AS (    -- days on which a zone has readings
        SELECT StorageZoneSK, MIN(ExposureDate) AS FirstRead, MAX(ExposureDate) AS LastRead
        FROM FactHourlyThermalExposure WHERE StorageZoneSK <> 0 GROUP BY 1
    ), zone_breach AS (
        SELECT i.SnapshotDate, i.WarehouseLotID, i.StorageZoneSK, SUM(e.DurationMinutes) AS OutMin,
               MIN(CASE WHEN e.TestBreachID IS NULL THEN 0 ELSE 1 END) AS OnlyTest
        FROM FactInventorySnapshot i JOIN stay s USING (WarehouseLotID, StorageZoneSK)
        JOIN FactExcursionEvent e ON e.StorageZoneSK = i.StorageZoneSK AND e.VehicleSK = 0
             AND e.StartDate BETWEEN s.InZoneFrom AND i.SnapshotDate
        WHERE i.StorageZoneSK <> 0 GROUP BY 1, 2, 3
    ), test_trip AS (
        SELECT DISTINCT ShipmentID FROM FactExcursionEvent WHERE TestBreachID IS NOT NULL AND ShipmentID IS NOT NULL
    )
    SELECT i.SnapshotDate, i.WarehouseID, i.MedicineID, i.ClosingQuantityPacks AS Packs, i.InventoryValuePKR AS Value,
           i.DaysRemainingShelfLife AS DaysLeft,
           COALESCE(c.HasLoggerFlag, 0) = 1 OR COALESCE(z.FirstRead <= i.SnapshotDate AND z.LastRead >= s.InZoneFrom, FALSE) AS HasData,
           COALESCE(c.ColdChainExcursionFlag, 0) = 1 OR b.OutMin IS NOT NULL AS OutOfRange,
           CASE WHEN c.ColdChainExcursionFlag = 1 THEN c.ExcursionMinutes ELSE 0 END + COALESCE(b.OutMin, 0) AS OutMin,
           COALESCE(b.OnlyTest, 1) = 1 AND (COALESCE(c.ColdChainExcursionFlag, 0) = 0 OR t.ShipmentID IS NOT NULL) AS OnlyTest
    FROM FactInventorySnapshot i JOIN stay s USING (WarehouseLotID, StorageZoneSK)
    LEFT JOIN FactShipmentColdChain c ON c.ShipmentID = i.InboundShipmentID
    LEFT JOIN test_trip t ON t.ShipmentID = i.InboundShipmentID
    LEFT JOIN zone_read z ON z.StorageZoneSK = i.StorageZoneSK
    LEFT JOIN zone_breach b ON b.SnapshotDate = i.SnapshotDate AND b.WarehouseLotID = i.WarehouseLotID AND b.StorageZoneSK = i.StorageZoneSK
    WHERE i.ClosingQuantityPacks > 0"""

# running totals, so 90 days of sales are one subtraction instead of 90 rows per position
SALES_90D = f"""
    WITH running AS (
        SELECT WarehouseID, MedicineID, SaleDate, SUM(QuantitySoldPacks) OVER w AS Packs, SUM(NetSalesPKR) OVER w AS PKR
        FROM FactWarehouseSales WINDOW w AS (PARTITION BY WarehouseID, MedicineID ORDER BY SaleDate)
    ), p AS (SELECT SnapshotDate, SnapshotDate - {SALES_DAYS} AS StartDay, WarehouseID, MedicineID FROM FactStockPosition)
    SELECT p.SnapshotDate, p.WarehouseID, p.MedicineID, COALESCE(a.Packs, 0) - COALESCE(b.Packs, 0) AS PacksSold90d,
           COALESCE(a.PKR, 0) - COALESCE(b.PKR, 0) AS NetSales90dPKR
    FROM p ASOF LEFT JOIN running a ON a.WarehouseID = p.WarehouseID AND a.MedicineID = p.MedicineID AND a.SaleDate <= p.SnapshotDate
           ASOF LEFT JOIN running b ON b.WarehouseID = p.WarehouseID AND b.MedicineID = p.MedicineID AND b.SaleDate <= p.StartDay"""

# each part has at most one row per position. They are built one by one as temp tables
PARTS = {
    "_lots": LOTS,
    "_sales90": SALES_90D,
    # lots added up per position
    "_lot_sum": f"""
    SELECT SnapshotDate, WarehouseID, MedicineID, COUNT(*) AS LotCount, MIN(DaysLeft) AS DaysToFirstExpiry,
           COALESCE(SUM(Packs) FILTER (WHERE DaysLeft BETWEEN 1 AND {EXPIRY_DAYS}), 0) AS PacksExpiring90d,
           COUNT(*) FILTER (WHERE HasData) AS LotsWithTempData, COUNT(*) FILTER (WHERE OutOfRange) AS LotsOutOfRange,
           COALESCE(SUM(Packs) FILTER (WHERE OutOfRange), 0) AS PacksOutOfRange,
           COALESCE(SUM(Value) FILTER (WHERE OutOfRange), 0) AS ValueOutOfRangePKR,
           COALESCE(MAX(OutMin), 0) AS MinutesOutOfRange,
           COALESCE(MIN(CASE WHEN OnlyTest THEN 1 ELSE 0 END) FILTER (WHERE OutOfRange), 0) AS OnlyTestBreachFlag
    FROM _lots GROUP BY 1, 2, 3""",
    # one row per warehouse, medicine and delivery day: the worst line counts
    "_arrival": """
    SELECT r.WarehouseSK, r.MedicineID, r.ActualDeliveryDate AS LastDeliveryDate, MAX(DeliveryDelayDays) AS LastDeliveryDelayDays,
           MIN(CASE WHEN p.OTIFFlag IN ('Y', 'Yes', '1') THEN 1 ELSE 0 END) AS LastDeliveryOTIFFlag
    FROM FactReplenishment r JOIN DimDeliveryProfile p USING (DeliveryProfileSK) GROUP BY 1, 2, 3""",
    # sent, but not there yet on that day
    "_on_the_way": """
    SELECT f.SnapshotDate, f.WarehouseID, f.MedicineID, SUM(r.ShippedQuantityPacks) AS PacksOnTheWay
    FROM FactStockPosition f JOIN FactReplenishment r ON r.WarehouseSK = f.WarehouseSK AND r.MedicineID = f.MedicineID
         AND r.DispatchDate <= f.SnapshotDate AND r.ActualDeliveryDate > f.SnapshotDate GROUP BY 1, 2, 3""",
    "_hospital": """
    SELECT d.FullDate AS DemandMonth, m.MedicineID,
           100.0 * SUM(h.UnfulfilledDemandPacks) / NULLIF(SUM(h.ActualConsumptionPacks + h.UnfulfilledDemandPacks), 0) AS HospitalUnmetPct
    FROM FactHospitalDemand h JOIN DimDate d ON d.DateSK = h.DemandMonthSK JOIN DimMedicine m ON m.MedicineSK = h.MedicineSK
    WHERE h.DemandMonthSK <> 0 AND h.MedicineSK <> 0 GROUP BY 1, 2""",
}
POSITIONS = """
    SELECT f.SnapshotDateSK, f.WarehouseSK, f.MedicineSK, f.StockStatusSK, f.AvailableQuantityPacks, f.AvgDailyDemandPacks,
           f.DaysOfCover, f.ShortfallQuantityPacks, f.ExcessQuantityPacks, f.InventoryValuePKR, f.ExcessValuePKR, f.StockoutRiskFlag,
           s.PacksSold90d, s.NetSales90dPKR, h.HospitalUnmetPct,
           COALESCE(l.LotCount, 0) AS LotCount, COALESCE(l.PacksExpiring90d, 0) AS PacksExpiring90d, l.DaysToFirstExpiry,
           a.LastDeliveryDate, a.LastDeliveryDelayDays, a.LastDeliveryOTIFFlag, COALESCE(o.PacksOnTheWay, 0) AS PacksOnTheWay,
           COALESCE(l.LotsWithTempData, 0) AS LotsWithTempData, COALESCE(l.LotsOutOfRange, 0) AS LotsOutOfRange,
           COALESCE(l.PacksOutOfRange, 0) AS PacksOutOfRange, COALESCE(l.ValueOutOfRangePKR, 0) AS ValueOutOfRangePKR,
           COALESCE(l.MinutesOutOfRange, 0) AS MinutesOutOfRange, COALESCE(l.OnlyTestBreachFlag, 0) AS OnlyTestBreachFlag,
           f.SnapshotDate, f.WarehouseID, f.MedicineID, f.SourceBatch
    FROM FactStockPosition f
    LEFT JOIN _sales90 s ON s.SnapshotDate = f.SnapshotDate AND s.WarehouseID = f.WarehouseID AND s.MedicineID = f.MedicineID
    LEFT JOIN _lot_sum l ON l.SnapshotDate = f.SnapshotDate AND l.WarehouseID = f.WarehouseID AND l.MedicineID = f.MedicineID
    LEFT JOIN _on_the_way o ON o.SnapshotDate = f.SnapshotDate AND o.WarehouseID = f.WarehouseID AND o.MedicineID = f.MedicineID
    LEFT JOIN _hospital h ON h.MedicineID = f.MedicineID AND h.DemandMonth = date_trunc('month', f.SnapshotDate)
    ASOF LEFT JOIN _arrival a ON a.WarehouseSK = f.WarehouseSK AND a.MedicineID = f.MedicineID AND a.LastDeliveryDate <= f.SnapshotDate"""


def choose_transfers(p):
    """For every short position: the warehouse with the most spare packs of that medicine
    on that day. The most urgent shortage picks first. Returns {row: (giving row, packs)}."""
    short = p[p.StockStatusSK.isin([1, 2, 3]) & (p.ShortfallQuantityPacks > 0) & (p.LotsOutOfRange == 0)]
    spare = p[(p.ExcessQuantityPacks > 0) & (p.LotsOutOfRange == 0)]
    left = spare.ExcessQuantityPacks.astype(int).to_dict()
    givers = {}
    for i, day, med in zip(spare.index, spare.SnapshotDate, spare.MedicineID):
        givers.setdefault((day, med), []).append(i)
    short = short.sort_values(["SnapshotDate", "StockStatusSK", "DaysOfCover", "NetSales90dPKR", "WarehouseID"],
                              ascending=[True, True, True, False, True], na_position="first")
    moves = {}
    for i, day, med, gap in zip(short.index, short.SnapshotDate, short.MedicineID, short.ShortfallQuantityPacks.astype(int)):
        options = givers.get((day, med))
        if options:
            best = max(options, key=lambda g: left[g])
            packs = min(gap, left[best])
            if packs >= MIN_SHARE_OF_GAP * gap:
                moves[i] = (best, packs)
                left[best] -= packs
    return moves


def load_inventory_360(**context):
    t0, con = time.time(), duck()
    for name, sql in PARTS.items():
        con.execute(f"CREATE TEMP TABLE {name} AS {sql}")
    p = con.execute(POSITIONS + "\n    ORDER BY f.SnapshotDate, f.WarehouseID, f.MedicineID").df()
    n = one(con, "SELECT COUNT(*) FROM FactStockPosition")
    if len(p) != n:
        raise AirflowException(f"the joins changed the number of rows: {len(p):,} instead of {n:,}")

    moves = choose_transfers(p)
    p["TransferPacks"] = pd.Series({i: v[1] for i, v in moves.items()}, dtype="float64").reindex(p.index).fillna(0).astype(int)
    p["TransferFromWarehouseSK"] = pd.Series({i: p.WarehouseSK.at[v[0]] for i, v in moves.items()}, dtype="float64").reindex(p.index).fillna(0).astype(int)

    # last rule first, so that the first rule wins
    p["ActionSK"] = 7
    for sk, rule in ((6, p.StockStatusSK == 5), (5, p.StockStatusSK == 3), (4, p.PacksExpiring90d > 0),
                     (3, p.StockStatusSK.isin([1, 2])), (2, p.TransferPacks > 0), (1, p.LotsOutOfRange > 0)):
        p.loc[rule, "ActionSK"] = sk
    p["UrgencyLevel"] = 4
    for level, rule in ((3, p.ActionSK == 6), (2, p.ActionSK.isin([2, 4, 5])), (1, (p.ActionSK == 1) | p.StockStatusSK.isin([1, 2]))):
        p.loc[rule, "UrgencyLevel"] = level
    p["_cover"] = p.DaysOfCover.astype(float).fillna(p.StockStatusSK.map({1: 0.0}).fillna(99999.0))
    order = p.sort_values(["SnapshotDate", "UrgencyLevel", "_cover", "NetSales90dPKR", "WarehouseID", "MedicineID"],
                          ascending=[True, True, True, False, True, True])
    p["PriorityRank"] = order.groupby("SnapshotDate").cumcount() + 1
    p["LoadRunID"], p["LoadedAt"], p["UpdatedAt"] = context["run_id"], datetime.now(), datetime.now()
    con.register("_p", p.drop(columns="_cover"))
    upsert(con, context, "FactInventory360", "_p", t0)
    con.close()


# ══════════════════════════════════════════════
# Task 5: checks
# ══════════════════════════════════════════════
def dq_checks(**context):
    checks, con = Checks("dag10_dq", context), duck(read_only=True)
    for t, (day, sk) in KEYS.items():
        checks.add(t, "one row per day, warehouse and medicine", one(con, f"""
            SELECT COUNT(*) - COUNT(DISTINCT ({day}, WarehouseID, MedicineID)) FROM {t}"""), one(con, f"SELECT COUNT(*) FROM {t}"))
        checks.add(t, "every row has a warehouse and a medicine", one(con, f"""
            SELECT COUNT(*) FROM {t} f LEFT JOIN DimWarehouse w USING (WarehouseSK) LEFT JOIN DimMedicine m USING (MedicineSK)
            WHERE w.WarehouseID IS DISTINCT FROM f.WarehouseID OR m.MedicineID IS DISTINCT FROM f.MedicineID"""))
        checks.add(t, "date keys point at the right day", one(con, f"""
            SELECT COUNT(*) FROM {t} f LEFT JOIN DimDate d ON d.DateSK = f.{sk} WHERE d.FullDate IS DISTINCT FROM f.{day}"""))
    a = con.execute("SELECT SUM(QuantitySoldPacks), SUM(NetSalesPKR) FROM FactWarehouseSales").fetchone()
    b = con.execute("SELECT SUM(QuantitySoldPacks), SUM(NetSalesAmountPKR) FROM FactPharmacySales").fetchone()
    checks.add("FactWarehouseSales", "same packs and net sales as FactPharmacySales",
               a[0] != b[0] or abs(float(a[1]) - float(b[1])) > 1000, None, "ERROR", f"{a[0]:,} packs, PKR {float(a[1]) / 1e6:,.1f}M")
    f = "FactInventory360"
    checks.add(f, "same positions and value as FactStockPosition", one(con, f"""
        SELECT COUNT(*) FROM FactStockPosition s FULL JOIN {f} f ON f.SnapshotDate = s.SnapshotDate AND f.WarehouseID = s.WarehouseID
               AND f.MedicineID = s.MedicineID
        WHERE f.InventoryValuePKR IS DISTINCT FROM s.InventoryValuePKR OR f.StockStatusSK IS DISTINCT FROM s.StockStatusSK"""))
    checks.add(f, "no warehouse gives away more than it can spare", one(con, f"""
        SELECT COUNT(*) FROM (SELECT SnapshotDate, MedicineID, TransferFromWarehouseSK AS g, SUM(TransferPacks) AS n FROM {f}
                              WHERE TransferPacks > 0 GROUP BY 1, 2, 3) t
        LEFT JOIN {f} s ON s.SnapshotDate = t.SnapshotDate AND s.MedicineID = t.MedicineID AND s.WarehouseSK = t.g
        WHERE t.n > COALESCE(s.ExcessQuantityPacks, 0) OR s.LotsOutOfRange > 0"""))
    checks.add(f, "every short position has an action", one(con, f"SELECT COUNT(*) FROM {f} WHERE StockoutRiskFlag = 1 AND ActionSK NOT IN (1, 2, 3)"))
    checks.add(f, "out of range only where there is data", one(con, f"SELECT COUNT(*) FROM {f} WHERE LotsOutOfRange > LotsWithTempData"))
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 6: views (a view holds no data)
# ══════════════════════════════════════════════
VIEWS = {
    # Power BI table: the last stock day of every month. The newest one is "today" on the page.
    "vw_360_actions": """
        WITH days AS (SELECT MAX(SnapshotDate) AS SnapshotDate FROM FactInventory360 GROUP BY date_trunc('month', SnapshotDate)),
        temp AS (SELECT MAX(ExposureDate) AS TempDataTo FROM FactHourlyThermalExposure)
        SELECT f.SourceBatch, f.SnapshotDate, f.WarehouseID, w.WarehouseName, w.Region, f.MedicineID, m.MedicineName, m.DiseaseCategory,
               s.StockStatus, a.ActionName, f.ActionSK AS ActionSort, f.UrgencyLevel, f.PriorityRank,
               CASE WHEN f.StockStatusSK = 1 THEN 0 ELSE f.DaysOfCover END AS DaysOfStockLeft,
               f.AvailableQuantityPacks, f.AvgDailyDemandPacks, f.ShortfallQuantityPacks, f.ExcessQuantityPacks,
               f.InventoryValuePKR, f.ExcessValuePKR, f.StockoutRiskFlag, f.PacksSold90d, f.NetSales90dPKR, f.HospitalUnmetPct,
               f.PacksExpiring90d, f.LastDeliveryDate, f.LastDeliveryDelayDays, f.LastDeliveryOTIFFlag, f.PacksOnTheWay,
               f.LotCount, f.LotsWithTempData, f.LotsOutOfRange, f.PacksOutOfRange, f.ValueOutOfRangePKR, f.MinutesOutOfRange,
               f.OnlyTestBreachFlag, f.TransferPacks, g.WarehouseName AS TransferFrom,
               CASE WHEN f.LastDeliveryDate IS NULL THEN 'None yet'
                    WHEN f.LastDeliveryDelayDays > 0 THEN f.LastDeliveryDelayDays || CASE WHEN f.LastDeliveryDelayDays = 1 THEN ' day late' ELSE ' days late' END
                    WHEN f.LastDeliveryOTIFFlag = 0 THEN 'Not in full' ELSE 'On time' END AS LastDelivery,
               CASE WHEN f.LotsOutOfRange > 0 THEN CASE WHEN f.OnlyTestBreachFlag = 1 THEN 'Out of range (test)' ELSE 'Out of range' END WHEN f.LotCount = 0 THEN 'No stock'
                    WHEN f.LotsWithTempData = 0 THEN 'No data yet' WHEN f.LotsWithTempData < f.LotCount THEN 'Partly checked'
                    ELSE 'In range' END AS TemperatureStatus,
               CASE f.ActionSK
                    WHEN 1 THEN 'Check ' || format('{:,}', f.PacksOutOfRange) || ' packs before shipping'
                    WHEN 2 THEN 'Move ' || format('{:,}', f.TransferPacks) || ' packs from ' || g.Region
                                || CASE WHEN f.TransferPacks < f.ShortfallQuantityPacks
                                        THEN ', order ' || format('{:,}', f.ShortfallQuantityPacks - f.TransferPacks) ELSE '' END
                    WHEN 3 THEN 'Order ' || format('{:,}', f.ShortfallQuantityPacks) || ' packs now'
                    WHEN 4 THEN 'Sell ' || format('{:,}', f.PacksExpiring90d) || ' packs first'
                    WHEN 5 THEN 'Order ' || format('{:,}', f.ShortfallQuantityPacks) || ' packs soon'
                    WHEN 6 THEN 'Stop ordering, ' || format('{:,}', f.ExcessQuantityPacks) || ' packs spare'
                    ELSE 'Nothing to do' END AS WhatToDo,
               temp.TempDataTo
        FROM FactInventory360 f JOIN days USING (SnapshotDate) CROSS JOIN temp
        JOIN DimWarehouse w ON w.WarehouseSK = f.WarehouseSK JOIN DimMedicine m ON m.MedicineSK = f.MedicineSK
        JOIN DimStockStatus s ON s.StockStatusSK = f.StockStatusSK JOIN DimAction a ON a.ActionSK = f.ActionSK
        LEFT JOIN DimWarehouse g ON g.WarehouseSK = f.TransferFromWarehouseSK AND f.TransferPacks > 0""",
    "vw_360_month": """
        SELECT SnapshotDate, WarehouseID, WarehouseName, Region, COUNT(*) AS Positions, SUM(StockoutRiskFlag) AS RunningOut,
               COUNT(*) FILTER (WHERE ActionSort = 1) AS CheckQuality, COUNT(*) FILTER (WHERE ActionSort = 2) AS MoveStock,
               COUNT(*) FILTER (WHERE ActionSort IN (3, 5)) AS OrderStock, COUNT(*) FILTER (WHERE ActionSort = 4) AS SellFirst,
               COUNT(*) FILTER (WHERE ActionSort = 6) AS StopOrdering, SUM(NetSales90dPKR) AS NetSales90dPKR,
               COALESCE(SUM(NetSales90dPKR) FILTER (WHERE StockoutRiskFlag = 1), 0) AS SalesAtRiskPKR,
               SUM(InventoryValuePKR) AS InventoryValuePKR, SUM(ExcessValuePKR) AS ExcessValuePKR
        FROM vw_360_actions GROUP BY 1, 2, 3, 4""",
}
EXPORTS = {"vw_360_actions": "SnapshotDate, PriorityRank", "vw_360_month": "SnapshotDate, WarehouseID"}

LATEST = "SnapshotDate = (SELECT MAX(SnapshotDate) FROM vw_360_actions)"
KPI_QUERIES = {
    "360_actions_today": f"""SELECT ActionName, COUNT(*) AS Positions, ROUND(SUM(NetSales90dPKR) / 1e6, 2) AS SalesMPKR
        FROM vw_360_actions WHERE {LATEST} GROUP BY ActionName, ActionSort ORDER BY ActionSort""",
    "360_urgent_list": f"""SELECT PriorityRank, MedicineName, Region, DaysOfStockLeft, LastDelivery, TemperatureStatus, WhatToDo
        FROM vw_360_actions WHERE {LATEST} AND UrgencyLevel = 1 ORDER BY PriorityRank""",
    "360_sales_at_risk": """SELECT SnapshotDate, SUM(RunningOut) AS RunningOut, ROUND(100 * SUM(SalesAtRiskPKR) / SUM(NetSales90dPKR), 1) AS SalesAtRiskPct
        FROM vw_360_month GROUP BY 1 ORDER BY 1 DESC""",
    "360_transfers": f"""SELECT TransferFrom, WarehouseName, COUNT(*) AS Medicines, SUM(TransferPacks) AS Packs
        FROM vw_360_actions WHERE {LATEST} AND TransferPacks > 0 GROUP BY 1, 2 ORDER BY Packs DESC""",
    "360_warehouses_today": f"SELECT WarehouseName, Positions, RunningOut, CheckQuality, MoveStock, OrderStock, StopOrdering FROM vw_360_month WHERE {LATEST} ORDER BY RunningOut DESC",
    "360_multi_fact_join": """SELECT year(f.SnapshotDate) AS y, w.Region, COUNT(*) AS PositionDays, SUM(f.StockoutRiskFlag) AS RiskDays,
               SUM(f.LotsOutOfRange) AS LotDaysOutOfRange, AVG(f.LastDeliveryOTIFFlag) AS LastDeliveryOTIF
        FROM FactInventory360 f JOIN DimWarehouse w USING (WarehouseSK) GROUP BY 1, 2 ORDER BY 1, 2""",
}


def build_views(**context):
    checks, con = Checks("dag10_views", context), duck()
    con.execute("""CREATE TABLE IF NOT EXISTS c360_query_performance_log (
        LogID INTEGER, RunID VARCHAR, Wave VARCHAR, QueryName VARCHAR, ExecutionTimeMs DOUBLE,
        ExecutedAt TIMESTAMP, Status VARCHAR, RowsReturned INTEGER, ErrorMessage VARCHAR)""")
    for name, sql in VIEWS.items():
        con.execute(f"CREATE OR REPLACE VIEW {name} AS {sql}")
    a = one(con, "SELECT COUNT(*) FROM vw_360_actions")
    b = one(con, """SELECT COUNT(*) FROM FactInventory360 WHERE SnapshotDate IN
                    (SELECT MAX(SnapshotDate) FROM FactInventory360 GROUP BY date_trunc('month', SnapshotDate))""")
    checks.add("vw_360_actions", "every position of the last day of each month", abs(a - b), b, "ERROR", f"{a:,} rows")
    checks.add("vw_360_actions", "every row says what to do", one(con, "SELECT COUNT(*) FROM vw_360_actions WHERE WhatToDo IS NULL"))
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 7 and 8: timed queries and files
# ══════════════════════════════════════════════
def run_kpi_queries(**context):
    checks, con = Checks("dag10_kpi_queries", context), duck()
    log_id, rows = one(con, "SELECT MAX(LogID) FROM c360_query_performance_log"), []
    for i, (name, sql) in enumerate(KPI_QUERIES.items(), 1):
        t0, err, n = time.time(), "", 0
        try:
            df = con.execute(sql).df()
            n = len(df)
            print(f"\n{name}\n{df.head(8).to_string(index=False)}")
        except Exception as e:
            err = str(e)[:300]
        ms = round((time.time() - t0) * 1000, 2)
        rows.append({"LogID": log_id + i, "RunID": context["run_id"], "Wave": "all", "QueryName": name, "ExecutionTimeMs": ms,
                     "ExecutedAt": datetime.now(), "Status": "FAILED" if err else "SUCCESS", "RowsReturned": n, "ErrorMessage": err})
        con.execute("INSERT INTO c360_query_performance_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", list(rows[-1].values()))
        checks.add(name, "query ran", bool(err), None, "ERROR", err or f"{n} rows, {ms:.1f} ms")
    con.close()
    save_log("c360_query_performance_log", rows)
    checks.finish()


def export_csvs(**context):
    checks, con = Checks("dag10_csv", context), duck(read_only=True)
    os.makedirs(EXPORT_DIR, exist_ok=True)
    for t, order in EXPORTS.items():
        path, n = os.path.join(EXPORT_DIR, f"{t}.csv"), one(con, f"SELECT COUNT(*) FROM {t}")
        try:
            con.execute(f"COPY (SELECT * FROM {t} ORDER BY {order}) TO '{path}' (HEADER, DELIMITER ',')")
        except Exception as e:
            raise AirflowException(f"could not write {path}. Close Power BI and Excel if they have it open, then run again: {e}")
        with open(path, "rb") as fh:
            got = sum(1 for _ in fh) - 1
        checks.add(t, "CSV has every row", abs(got - n), n, "ERROR", f"{n:,} rows")
    con.close()
    checks.finish()


dag = DAG(
    dag_id="dag_10_inventory_360",
    default_args={"owner": "clarity_pharma", "retries": 1, "retry_delay": timedelta(minutes=1)},
    description="360: joins sales, inventory and cold chain, and picks an action per warehouse and medicine",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["360", "constellation", "kpi", "export"],
)

previous = None
for fn in (check_inputs, create_schema, load_warehouse_sales, load_inventory_360, dq_checks, build_views, run_kpi_queries, export_csvs):
    task = PythonOperator(task_id=fn.__name__, python_callable=fn, dag=dag)
    if previous:
        previous >> task
    previous = task
