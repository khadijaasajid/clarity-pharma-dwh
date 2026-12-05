"""
Verify dag_05 (INV transform) - READ ONLY
=========================================
Checks the inventory star schema in DuckDB against the INV staging tables.
DuckDB is opened read_only=True and Postgres in a READ ONLY session, so this
script cannot change anything. It writes no files.

Run from PowerShell (repo folder), when no DAG is running:
    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag05.py

Exit code 0 = PASS (warnings allowed), 1 = at least one FAIL.

Sections:
  A. Tables exist, Unknown rows (SK 0), seeds
  B. Dimensions: unique natural keys and SKs, row counts vs staging
  C. Facts per wave: rows = staging rows, measure sums = staging
  D. Fact keys: natural keys unique (incl. one row per lot per day), every SK exists in its
     dimension, no Unknown keys
  E. Option B: stored MedicineSK / DateSKs still match MedicineID / real dates
  F. Cross-fact links and FactStockPosition reconciliation
  G. Derived measures in range (clamps applied, flags consistent)
  H. Latest dag_05 check run per wave and stage has 0 errors
  I. KPI snapshot (info)
"""

import os
import sys

import duckdb
import pandas as pd
from sqlalchemy import create_engine, event, text

DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
STAGING_CONN = os.environ.get(
    "STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
WAVES = ["baseline", "batch_1", "batch_2"]
RESULTS = []


def res(section, name, ok, detail="", warn=False):
    status = "PASS" if ok else ("WARN" if warn else "FAIL")
    RESULTS.append((section, name, status, str(detail)))
    print(f"  [{status}] {name}{' | ' + str(detail) if detail != '' else ''}")


def main():
    engine = create_engine(STAGING_CONN)

    @event.listens_for(engine, "connect")
    def _ro(dbapi_con, _):
        cur = dbapi_con.cursor()
        cur.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
        cur.close()

    def pgq(sql, **p):
        return pd.read_sql(text(sql), engine, params=p)

    try:
        con = duckdb.connect(DUCKDB_PATH, read_only=True)
    except Exception as e:
        print(f"Cannot open {DUCKDB_PATH} read-only ({e}). Is a DAG still running? Try again when it has finished.")
        return 1

    def one(sql, params=None):
        v = con.execute(sql, params or []).fetchone()[0]
        return 0 if v is None else v

    # ── A ──
    print("\nA. Tables, Unknown rows, seeds")
    tables = set(con.execute("SELECT table_name FROM information_schema.tables").df().table_name)
    dims = {"DimWarehouse": "WarehouseSK", "DimStorageZone": "StorageZoneSK", "DimProductionBatch": "BatchSK",
            "DimCarrier": "CarrierSK", "DimInventoryProfile": "InventoryProfileSK",
            "DimDeliveryProfile": "DeliveryProfileSK", "DimStockStatus": "StockStatusSK"}
    facts = ["FactReplenishment", "FactInventorySnapshot", "FactStockPosition"]
    for t in list(dims) + facts + ["DimMedicine", "DimDate"]:
        res("A", f"{t} exists", t in tables)
    if not all(t in tables for t in list(dims) + facts):
        return summary()
    for t, sk in dims.items():
        res("A", f"{t}: one Unknown row (SK 0)", one(f"SELECT COUNT(*) FROM {t} WHERE {sk} = 0") == 1)
    res("A", "DimStockStatus: 5 bands seeded",
        one("SELECT COUNT(*) FROM DimStockStatus WHERE StockStatusSK BETWEEN 1 AND 5") == 5)
    res("A", "Phase 1 DimMedicine / DimDate have SK 0",
        one("SELECT COUNT(*) FROM DimMedicine WHERE MedicineSK = 0") == 1
        and one("SELECT COUNT(*) FROM DimDate WHERE DateSK = 0") == 1)

    # ── B ──
    print("\nB. Dimensions")
    nks = {"DimWarehouse": "WarehouseID", "DimStorageZone": "StorageZoneID",
           "DimProductionBatch": "ProductionBatchID", "DimCarrier": "CarrierID"}
    for t, nk in nks.items():
        sk = dims[t]
        res("B", f"{t}: {nk} unique", one(f"SELECT COUNT(*) - COUNT(DISTINCT {nk}) FROM {t}") == 0)
        res("B", f"{t}: {sk} unique", one(f"SELECT COUNT(*) - COUNT(DISTINCT {sk}) FROM {t}") == 0)
    stg = {
        "DimWarehouse": pgq('SELECT COUNT(DISTINCT "WarehouseID") AS n FROM inv_warehouse_snapshot').n[0],
        "DimStorageZone": pgq('SELECT COUNT(DISTINCT "StorageZoneID") AS n FROM inv_warehouse_snapshot').n[0],
        "DimProductionBatch": pgq('SELECT COUNT(*) AS n FROM inv_manufacturing').n[0],
        "DimCarrier": pgq('SELECT COUNT(DISTINCT "CarrierID") AS n FROM inv_deliveries').n[0],
    }
    for t, n in stg.items():
        got = one(f"SELECT COUNT(*) FROM {t} WHERE {dims[t]} <> 0")
        res("B", f"{t}: rows = distinct in staging", got == n, f"dim {got:,}, staging {int(n):,}")
    res("B", "DimWarehouse: Region set for all", one("SELECT COUNT(*) FROM DimWarehouse WHERE WarehouseSK <> 0 "
                                                       "AND Region = 'Unknown'") == 0)
    res("B", "DimStorageZone: every zone has a warehouse",
        one("SELECT COUNT(*) FROM DimStorageZone z WHERE StorageZoneSK <> 0 AND NOT EXISTS "
            "(SELECT 1 FROM DimWarehouse w WHERE w.WarehouseSK = z.WarehouseSK AND w.WarehouseSK <> 0)") == 0)
    for t, cols in (("DimDeliveryProfile", "OnTimeDeliveryFlag, InFullDeliveryFlag, OTIFFlag, ColdChainRequiredFlag, "
                                           "TemperatureMonitoringRequiredFlag, TemperatureExcursionFlag, DeliveryExceptionReason"),
                    ("DimInventoryProfile", "InventoryStatus, WarehouseActivityStatus, CycleCountPerformedFlag, ExpiryRiskBucket")):
        res("B", f"{t}: combinations unique",
            one(f"SELECT COUNT(*) - (SELECT COUNT(*) FROM (SELECT DISTINCT {cols} FROM {t})) FROM {t}") == 0)

    # ── C ──
    print("\nC. Facts per wave vs staging")
    for w in WAVES:
        for s_tab, f_tab in (("inv_deliveries", "FactReplenishment"), ("inv_warehouse_snapshot", "FactInventorySnapshot")):
            n_s = int(pgq(f'SELECT COUNT(*) AS n FROM {s_tab} WHERE "SourceBatch" = :w', w=w).n[0])
            n_f = one(f"SELECT COUNT(*) FROM {f_tab} WHERE SourceBatch = ?", [w])
            res("C", f"{f_tab} {w}: rows = staging", n_s == n_f and n_f > 0, f"fact {n_f:,}, staging {n_s:,}")
        n_pos = one("SELECT COUNT(*) FROM (SELECT DISTINCT SnapshotDate, WarehouseID, MedicineID "
                    "FROM FactInventorySnapshot WHERE SourceBatch = ?)", [w])
        n_sp = one("SELECT COUNT(*) FROM FactStockPosition WHERE SourceBatch = ?", [w])
        res("C", f"FactStockPosition {w}: rows = warehouse x medicine x day positions", n_pos == n_sp and n_sp > 0,
            f"{n_sp:,} vs {n_pos:,}")
        for s_tab, f_tab, cols in (
                ("inv_warehouse_snapshot", "FactInventorySnapshot",
                 ["OpeningQuantityPacks", "AvailableQuantityPacks", "ClosingQuantityPacks", "ShippedQuantityPacks",
                  "ExpiredQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks"]),
                ("inv_deliveries", "FactReplenishment",
                 ["ShippedQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks", "ShortQuantityPacks"])):
            sql = ", ".join('SUM("%s") AS "%s"' % (c, c) for c in cols)
            s_sum = pgq(f'SELECT {sql} FROM {s_tab} WHERE "SourceBatch" = :w', w=w).iloc[0]
            f_sum = con.execute(f"SELECT {', '.join(f'SUM({c})' for c in cols)} FROM {f_tab} WHERE SourceBatch = ?",
                                [w]).fetchone()
            bad = [c for c, v in zip(cols, f_sum) if abs(float(s_sum[c] or 0) - float(v or 0)) > 0.5]
            res("C", f"{f_tab} {w}: {len(cols)} measure sums = staging", not bad, ", ".join(bad))
        fr = float(pgq('SELECT SUM("FreightCostUSD") AS f FROM inv_deliveries WHERE "SourceBatch" = :w', w=w).f[0] or 0)
        ff = float(one("SELECT SUM(FreightCostPKR) FROM FactReplenishment WHERE SourceBatch = ?", [w]))
        res("C", f"FactReplenishment {w}: FreightCostPKR = USD x 280", abs(fr * 280 - ff) < 1,
            f"{fr * 280:,.2f} vs {ff:,.2f}")

    # ── D ──
    print("\nD. Fact keys")
    res("D", "FactInventorySnapshot: InventorySnapshotID unique",
        one("SELECT COUNT(*) - COUNT(DISTINCT InventorySnapshotID) FROM FactInventorySnapshot") == 0)
    res("D", "FactInventorySnapshot: InventorySnapshotSK unique",
        one("SELECT COUNT(*) - COUNT(DISTINCT InventorySnapshotSK) FROM FactInventorySnapshot") == 0)
    res("D", "FactReplenishment: ShipmentID + line unique",
        one("SELECT COUNT(*) - COUNT(DISTINCT (ShipmentID, ShipmentLineNumber)) FROM FactReplenishment") == 0)
    res("D", "FactStockPosition: date + warehouse + medicine unique",
        one("SELECT COUNT(*) - COUNT(DISTINCT (SnapshotDate, WarehouseID, MedicineID)) FROM FactStockPosition") == 0)
    n = one("SELECT COUNT(*) - COUNT(DISTINCT (WarehouseLotID, SnapshotDate)) FROM FactInventorySnapshot")
    res("D", "FactInventorySnapshot: one row per lot per day", n == 0,
        f"{n:,} extra rows (run scripts/repair_dup_lot_days.py --apply)" if n else "")
    n = int(pgq('''SELECT COALESCE(SUM(c - 1), 0) AS n FROM (SELECT COUNT(*) AS c FROM inv_warehouse_snapshot
                    GROUP BY "WarehouseLotID", "SnapshotDate" HAVING COUNT(*) > 1) x''').n[0])
    res("D", "staging inv_warehouse_snapshot: one row per lot per day", n == 0, f"{n:,} extra rows" if n else "")
    pk = dict(dims, DimMedicine="MedicineSK", DimDate="DateSK")
    fks = {"FactInventorySnapshot": [("SnapshotDateSK", "DimDate"), ("BatchExpiryDateSK", "DimDate"),
                                     ("MedicineSK", "DimMedicine"), ("WarehouseSK", "DimWarehouse"),
                                     ("StorageZoneSK", "DimStorageZone"), ("BatchSK", "DimProductionBatch"),
                                     ("InventoryProfileSK", "DimInventoryProfile")],
           "FactReplenishment": [("DispatchDateSK", "DimDate"), ("PromisedDeliveryDateSK", "DimDate"),
                                 ("ActualDeliveryDateSK", "DimDate"), ("MedicineSK", "DimMedicine"),
                                 ("WarehouseSK", "DimWarehouse"), ("BatchSK", "DimProductionBatch"),
                                 ("CarrierSK", "DimCarrier"), ("DeliveryProfileSK", "DimDeliveryProfile")],
           "FactStockPosition": [("SnapshotDateSK", "DimDate"), ("MedicineSK", "DimMedicine"),
                                 ("WarehouseSK", "DimWarehouse"), ("StockStatusSK", "DimStockStatus")]}
    for f, cols in fks.items():
        for col, dim in cols:
            orphan = one(f"SELECT COUNT(*) FROM {f} x WHERE NOT EXISTS (SELECT 1 FROM {dim} d WHERE d.{pk[dim]} = x.{col})")
            res("D", f"{f}.{col} exists in {dim}", orphan == 0, f"{orphan:,} orphans")
            zero = one(f"SELECT COUNT(*) FROM {f} WHERE {col} = 0")
            is_expiry = col == "BatchExpiryDateSK"
            res("D", f"{f}.{col} not Unknown (0)", zero == 0, f"{zero:,} rows",
                warn=is_expiry)   # expiry beyond Phase 1 calendar is allowed (real date kept)

    # ── E ──
    print("\nE. Option B: keys still match natural values (fails after a dag_02 rebuild until re-key)")
    for f, dcol in (("FactInventorySnapshot", "SnapshotDate"), ("FactReplenishment", "DispatchDate"),
                    ("FactStockPosition", "SnapshotDate")):
        n = one(f"SELECT COUNT(*) FROM {f} x JOIN DimMedicine m ON m.MedicineSK = x.MedicineSK "
                "WHERE m.MedicineID <> x.MedicineID")
        res("E", f"{f}: MedicineSK belongs to MedicineID", n == 0, f"{n:,} rows")
        n = one(f"""SELECT COUNT(*) FROM {f} x JOIN DimMedicine m ON m.MedicineSK = x.MedicineSK
                    WHERE x.{dcol} > m.ValidTo OR (x.{dcol} < m.ValidFrom AND m.ValidFrom >
                          (SELECT MIN(ValidFrom) FROM DimMedicine v WHERE v.MedicineID = m.MedicineID))""")
        res("E", f"{f}: MedicineSK version valid on {dcol}", n == 0, f"{n:,} rows")
    for f, sk, dcol in (("FactInventorySnapshot", "SnapshotDateSK", "SnapshotDate"),
                        ("FactInventorySnapshot", "BatchExpiryDateSK", "BatchExpiryDate"),
                        ("FactReplenishment", "DispatchDateSK", "DispatchDate"),
                        ("FactReplenishment", "ActualDeliveryDateSK", "ActualDeliveryDate"),
                        ("FactStockPosition", "SnapshotDateSK", "SnapshotDate")):
        n = one(f"SELECT COUNT(*) FROM {f} x JOIN DimDate d ON d.DateSK = x.{sk} WHERE x.{sk} <> 0 AND d.FullDate <> x.{dcol}")
        res("E", f"{f}: {sk} = {dcol}", n == 0, f"{n:,} rows")
    scd = con.execute("""SELECT f.MedicineID, COUNT(DISTINCT f.MedicineSK) FROM FactInventorySnapshot f
                         JOIN (SELECT MedicineID FROM DimMedicine GROUP BY 1 HAVING COUNT(*) > 1) v USING (MedicineID)
                         GROUP BY 1 ORDER BY 1""").fetchall()
    print(f"  [INFO] SCD2 medicines and versions used in FactInventorySnapshot: {scd}")

    # ── F ──
    print("\nF. Cross-fact links and position reconciliation")
    n = one("""SELECT COUNT(*) FROM FactInventorySnapshot s LEFT JOIN FactReplenishment r
               ON r.ShipmentID = s.InboundShipmentID AND r.ShipmentLineNumber = s.InboundShipmentLineNumber
               WHERE r.ShipmentID IS NULL""")
    res("F", "every lot's inbound line is in FactReplenishment", n == 0, f"{n:,} rows")
    n = one("""SELECT COUNT(*) FROM FactInventorySnapshot s JOIN FactReplenishment r
               ON r.ShipmentID = s.InboundShipmentID AND r.ShipmentLineNumber = s.InboundShipmentLineNumber
               WHERE r.BatchSK <> s.BatchSK OR r.WarehouseSK <> s.WarehouseSK OR r.MedicineID <> s.MedicineID""")
    res("F", "lot batch / warehouse / medicine = its replenishment line", n == 0, f"{n:,} rows")
    n = one("""SELECT COUNT(*) FROM (
                 SELECT SnapshotDate, WarehouseID, MedicineID, SUM(AvailableQuantityPacks) a, SUM(ClosingQuantityPacks) c,
                        SUM(InventoryValuePKR) v, COUNT(DISTINCT WarehouseLotID) l
                 FROM FactInventorySnapshot GROUP BY 1, 2, 3) s
               JOIN FactStockPosition p USING (SnapshotDate, WarehouseID, MedicineID)
               WHERE p.AvailableQuantityPacks <> s.a OR p.ClosingQuantityPacks <> s.c
                  OR ABS(p.InventoryValuePKR - s.v) > 0.05 OR p.LotCount <> s.l""")
    res("F", "each position = sum of its lots (available, closing, value, lot count)", n == 0, f"{n:,} positions")

    # ── G ──
    print("\nG. Derived measures")
    rules = [
        ("FactInventorySnapshot", "RemainingShelfLifePct NOT BETWEEN 0 AND 100"),
        ("FactInventorySnapshot", "DaysRemainingShelfLife <> GREATEST(DATEDIFF('day', SnapshotDate, BatchExpiryDate), 0)"),
        ("FactInventorySnapshot", "NearExpiryFlag <> CASE WHEN DATEDIFF('day', SnapshotDate, BatchExpiryDate) <= 180 THEN 1 ELSE 0 END"),
        ("FactInventorySnapshot", "ABS(InventoryValuePKR - ClosingQuantityPacks * UnitCostPKR) > 0.05"),
        ("FactInventorySnapshot", "AtRiskValuePKR <> CASE WHEN DATEDIFF('day', SnapshotDate, BatchExpiryDate) BETWEEN 1 AND 90 "
                                  "THEN InventoryValuePKR ELSE 0 END"),
        ("FactInventorySnapshot", "UnitCostPKR IS NULL OR UnitCostPKR <= 0"),
        ("FactInventorySnapshot", "StockoutFlag NOT IN (0, 1) OR FEFOComplianceFlag NOT IN (0, 1) OR BelowMinShelfLifeFlag NOT IN (0, 1)"),
        ("FactReplenishment", "ShelfLifeAtReceiptPct NOT BETWEEN 0 AND 100 OR ReleaseToDeliveryDays < 0 OR ShelfLifeAtReceiptDays < 0"),
        ("FactReplenishment", "DeliveryDelayDays <> DATEDIFF('day', PromisedDeliveryDate, ActualDeliveryDate)"),
        ("FactReplenishment", "ABS(FreightCostPerPackPKR) > 100000"),
        ("FactStockPosition", "StockoutRiskFlag <> CASE WHEN StockStatusSK IN (1, 2) THEN 1 ELSE 0 END"),
        ("FactStockPosition", "(StockStatusSK = 1) <> (AvailableQuantityPacks <= 0)"),
        ("FactStockPosition", "ShortfallQuantityPacks < 0 OR ExcessQuantityPacks < 0 OR DaysOfCover < 0 OR AvgDailyDemandPacks < 0"),
        ("FactStockPosition", "ShortfallQuantityPacks <> GREATEST(ReorderPointPacks - AvailableQuantityPacks, 0)"),
    ]
    for t, cond in rules:
        n = one(f"SELECT COUNT(*) FROM {t} WHERE {cond}")
        res("G", f"{t}: 0 rows where {cond[:80]}", n == 0, f"{n:,} rows")

    # ── H ──
    print("\nH. Latest dag_05 check runs")
    try:
        m = pgq('SELECT "RunID", "Wave", "Stage", "Status", "MeasuredAt" FROM inv_dwh_check_metrics')
        for w in WAVES:
            for stage in ("check_inputs", "create_inv_schema", "load_dimensions", "fact_replenishment",
                          "fact_inventory_snapshot", "fact_stock_position", "dq_checks"):
                st = m[(m.Wave == w) & (m.Stage == stage)]
                if st.empty:
                    res("H", f"{w} {stage} logged", False)
                    continue
                last_run = st.groupby("RunID").MeasuredAt.max().idxmax()
                last = st[st.RunID == last_run]
                n_fail = int((last.Status == "FAIL").sum())
                res("H", f"{w} latest {stage}: 0 errors", n_fail == 0,
                    f"{int((last.Status == 'WARN').sum())} warnings, {n_fail} errors")
        t = pgq('SELECT "Wave", "Object", SUM("RowsInserted") AS ins, COUNT(*) AS runs FROM inv_transform_metrics '
                'GROUP BY 1, 2 ORDER BY 1, 2')
        for r in t.itertuples(index=False):
            print(f"  [INFO] {r.Wave:9s} {r.Object:22s} inserted {int(r.ins):>9,} over {r.runs} run(s)")
    except Exception as e:
        res("H", "dag_05 metrics tables readable", False, str(e)[:200])

    # ── I ──
    print("\nI. KPI snapshot (latest SnapshotDate)")
    last = one("SELECT MAX(SnapshotDate) FROM FactStockPosition")
    k = con.execute("""SELECT s.StockStatus, COUNT(*) FROM FactStockPosition p JOIN DimStockStatus s USING (StockStatusSK)
                       WHERE p.SnapshotDate = ? GROUP BY 1 ORDER BY MIN(s.SortOrder)""", [last]).fetchall()
    print(f"  [INFO] {last}: stock status {k}")
    v = con.execute("""SELECT ROUND(SUM(InventoryValuePKR)/1e6,1), ROUND(SUM(AtRiskValuePKR)/1e6,1)
                       FROM FactInventorySnapshot WHERE SnapshotDate = ?""", [last]).fetchone()
    print(f"  [INFO] stock value PKR {v[0]}M, at-risk (1-90 days) PKR {v[1]}M")
    con.close()
    return summary()


def summary():
    df = pd.DataFrame(RESULTS, columns=["Section", "Check", "Status", "Detail"])
    n_fail, n_warn = int((df.Status == "FAIL").sum()), int((df.Status == "WARN").sum())
    print("\n" + "=" * 70)
    if n_fail:
        print(f"RESULT: FAIL  ({len(df) - n_fail - n_warn} passed, {n_warn} warnings, {n_fail} failed)")
        print(df[df.Status == "FAIL"][["Section", "Check", "Detail"]].to_string(index=False))
    else:
        print(f"RESULT: PASS  ({len(df) - n_warn} passed, {n_warn} warnings, 0 failed)")
    if n_warn:
        print("\nWarnings:")
        print(df[df.Status == "WARN"][["Section", "Check", "Detail"]].to_string(index=False))
    print("=" * 70)
    return 1 if n_fail else 0


if __name__ == "__main__":
    sys.exit(main())
