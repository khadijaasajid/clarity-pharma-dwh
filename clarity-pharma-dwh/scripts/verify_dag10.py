"""
Bonus phase - verify what dag_10 made (READ ONLY)
=================================================
Works the main numbers out again in a different way from the source tables and
compares them with FactInventory360 and the Power BI file. It changes nothing.

    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag10.py
"""

import os
import sys

import duckdb
import pandas as pd
from sqlalchemy import create_engine, text

DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
CSV = "/opt/airflow/data/exports/c360/vw_360_actions.csv"
CONN = os.environ.get("STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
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
lost = [t for t in ("FactWarehouseSales", "FactInventory360", "DimAction", "vw_360_actions", "c360_query_performance_log") if t not in have]
if lost or not os.path.exists(CSV):
    print(f"Not there yet: {lost or CSV}. Run dag_10_inventory_360 first.")
    sys.exit(1)


def one(sql, params=None):
    return duck.execute(sql, params or []).fetchone()[0] or 0


day = one("SELECT MAX(SnapshotDate) FROM FactInventory360")
f = duck.execute("""SELECT f.*, a.ActionName FROM FactInventory360 f JOIN DimAction a USING (ActionSK)
                    WHERE SnapshotDate = ? ORDER BY WarehouseID, MedicineID""", [day]).df()
key = ["WarehouseID", "MedicineID"]

print("\n=== Tables ===")
n = one("SELECT COUNT(*) FROM FactInventory360")
check("FactInventory360: one row per day, warehouse and medicine",
      n == one("SELECT COUNT(DISTINCT (SnapshotDate, WarehouseID, MedicineID)) FROM FactInventory360"), f"{n:,} rows")
check("same positions as FactStockPosition", n == one("SELECT COUNT(*) FROM FactStockPosition"))
check("DimAction: 7 actions", one("SELECT COUNT(*) FROM DimAction") == 7)
a = duck.execute("SELECT SUM(QuantitySoldPacks), SUM(NetSalesPKR), SUM(SaleLines) FROM FactWarehouseSales").fetchone()
b = duck.execute("SELECT SUM(QuantitySoldPacks), SUM(NetSalesAmountPKR), COUNT(*) FROM FactPharmacySales").fetchone()
check("FactWarehouseSales: same sales as Phase 1", a[0] == b[0] and a[2] == b[2] and abs(float(a[1]) - float(b[1])) < 1000,
      f"{a[2]:,} sales, PKR {float(a[1]) / 1e6:,.1f}M")

print(f"\n=== Each mart on the latest stock day, {day:%d/%m/%Y} ===")
start = (pd.Timestamp(day) - pd.Timedelta(days=90)).date()
s = pd.read_sql(text("""SELECT "SalesDate", "SourceWarehouseID" AS "WarehouseID", "MedicineID", "QuantitySoldPacks" AS q, "NetSalesAmountUSD" * 280 AS pkr
                        FROM pharmacy_sales WHERE "SalesDate" LIKE :a OR "SalesDate" LIKE :b"""),
                create_engine(CONN), params={"a": f"%/{day:%Y}", "b": f"{day:%Y}-%"})
s["d"] = pd.to_datetime(s.SalesDate, format="ISO8601", errors="coerce").fillna(pd.to_datetime(s.SalesDate, format="%d/%m/%Y", errors="coerce"))
if start.year == day.year:
    s = s[(s.d > pd.Timestamp(start)) & (s.d <= pd.Timestamp(day))].groupby(key)[["q", "pkr"]].sum()
    x = f.join(s, on=key).fillna({"q": 0, "pkr": 0})
    check("sales: last 90 days equal file 05", (x.PacksSold90d == x.q).all() and ((x.NetSales90dPKR.astype(float) - x.pkr).abs() < 1).all(),
          f"PKR {x.pkr.sum() / 1e6:.1f}M")
else:
    print("  [SKIP] sales of the last 90 days (they start in the year before)")
x = duck.execute("SELECT WarehouseID, MedicineID, SUM(ClosingQuantityPacks) AS c FROM FactInventorySnapshot WHERE SnapshotDate = ? GROUP BY 1, 2", [day]).df()
check("stock: same warehouses and medicines as file 04", set(map(tuple, x[key].values)) == set(map(tuple, f[key].values)), f"{len(f)} positions")
r = duck.execute("""SELECT w.WarehouseID, r.MedicineID, r.ActualDeliveryDate AS d, r.DeliveryDelayDays AS late FROM FactReplenishment r
                    JOIN DimWarehouse w USING (WarehouseSK) WHERE r.ActualDeliveryDate <= ?""", [day]).df()
r = r[r.d == r.groupby(key).d.transform("max")].groupby(key).agg(d=("d", "max"), late=("late", "max"))
x = f.join(r, on=key)
check("supply: last delivery and days late", ((x.LastDeliveryDate == x.d) | (x.LastDeliveryDate.isna() & x.d.isna())).all()
      and (x.LastDeliveryDelayDays.fillna(-99) == x.late.fillna(-99)).all())

# cold chain, lot by lot in plain Python
lots = duck.execute("""SELECT i.WarehouseID, i.MedicineID, i.WarehouseLotID, i.StorageZoneSK, i.InboundShipmentID, i.ClosingQuantityPacks AS packs,
    (SELECT MIN(SnapshotDate) FROM FactInventorySnapshot j WHERE j.WarehouseLotID = i.WarehouseLotID AND j.StorageZoneSK = i.StorageZoneSK) AS since
    FROM FactInventorySnapshot i WHERE i.SnapshotDate = ? AND i.ClosingQuantityPacks > 0""", [day]).df()
ev = duck.execute("SELECT StorageZoneSK, StartDate FROM FactExcursionEvent WHERE VehicleSK = 0 AND StorageZoneSK <> 0 AND StartDate <= ?", [day]).df()
bad_trip = set(duck.execute("SELECT ShipmentID FROM FactShipmentColdChain WHERE ColdChainExcursionFlag = 1").df().ShipmentID)
lots["bad"] = [l.InboundShipmentID in bad_trip or bool(((ev.StorageZoneSK == l.StorageZoneSK) & (ev.StartDate >= l.since)).any()) for l in lots.itertuples()]
x = f.join(lots[lots.bad].groupby(key).agg(n=("bad", "size"), p=("packs", "sum")), on=key).fillna({"n": 0, "p": 0})
check("temperature: lots and packs out of range", (x.LotsOutOfRange == x.n).all() and (x.PacksOutOfRange == x.p).all(),
      f"{int(x.n.sum())} of {len(lots)} lots, {int(f.LotsWithTempData.sum())} with sensor data")

print("\n=== The actions ===")
t = f[f.TransferPacks > 0]
w = f.set_index(["WarehouseSK", "MedicineID"])
used = t.groupby(["TransferFromWarehouseSK", "MedicineID"]).TransferPacks.sum()
check("moved packs exist and are spare", all(used[k] <= w.ExcessQuantityPacks.get(k, 0) and w.LotsOutOfRange.get(k, 1) == 0 for k in used.index),
      f"{len(t)} moves, {int(t.TransferPacks.sum()):,} packs")
check("a move never brings more than what is missing", (t.TransferPacks <= t.ShortfallQuantityPacks).all())
check("nothing that is running out is left without an action", f[f.StockoutRiskFlag == 1].ActionSK.isin([1, 2, 3]).all(), f"{int(f.StockoutRiskFlag.sum())} running out")
check("stock out of range is always 'Check quality'", ((f.LotsOutOfRange > 0) == (f.ActionSK == 1)).all())
check("ranks run from 1 without gaps", sorted(f.PriorityRank) == list(range(1, len(f) + 1)))

print("\n=== File for Power BI ===")
c = pd.read_csv(CSV, parse_dates=["SnapshotDate"])
check("vw_360_actions.csv", len(c) == one("SELECT COUNT(*) FROM vw_360_actions"), f"{len(c):,} rows, {c.SnapshotDate.nunique()} months")
now = c[c.SnapshotDate == c.SnapshotDate.max()]
check("latest day in the file = latest day in the table", now.SnapshotDate.iloc[0] == pd.Timestamp(day) and len(now) == len(f))
q = duck.execute("SELECT Status, ExecutionTimeMs FROM c360_query_performance_log WHERE RunID = (SELECT RunID FROM c360_query_performance_log ORDER BY LogID DESC LIMIT 1)").df()
check("last run: all queries successful", (q.Status == "SUCCESS").all(), f"{len(q)} queries, {q.ExecutionTimeMs.sum():.0f} ms in total")

print("\n=== What Power BI will show (Year = All) ===")
risk = now[now.StockoutRiskFlag == 1]
print(f"  Sales at risk        {100 * risk.NetSales90dPKR.sum() / now.NetSales90dPKR.sum():.1f}%")
print(f"  Running out          {len(risk)} of {len(now)}")
print(f"  Value to check       PKR {now.ValueOutOfRangePKR.sum() / 1e6:.0f}M in {int(now.LotsOutOfRange.sum())} lots")
print(f"  Lots with sensor data {int(now.LotsWithTempData.sum())} of {int(now.LotCount.sum())}, sensor data up to {pd.Timestamp(now.TempDataTo.iloc[0]):%d/%m/%Y}\n")
print(now.groupby(["ActionSort", "ActionName"]).size().rename("Medicines").reset_index().drop(columns="ActionSort").to_string(index=False))
print(f"\nRESULT: {'PASS' if not failed else 'FAIL'} ({passed} passed, {failed} failed)")
sys.exit(1 if failed else 0)
