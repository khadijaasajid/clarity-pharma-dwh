"""
verify_dag06.py - read-only check that dag_06_inv_rekey_kpis worked
===================================================================
Opens DuckDB read-only and Postgres in a read-only session. Changes nothing.
Run when no DAG is running:

    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag06.py

Exit code 0 = PASS (warnings allowed), 1 = at least one FAIL.

Sections:
  A. Objects exist: 5 views, query log, re-key log
  B. Option B keys in sync: every MedicineSK / DateSK of the 3 INV facts equals
     the Phase 1 key of the row's MedicineID (version valid on its date) and
     real dates. Checked with plain SQL, independent of dag_06's own code.
  C. Views reconcile with the facts, per wave (SourceBatch), so a Power BI
     wave filter shows exactly that wave's data; KPI % in 0..100; no NULLs
  D. Timed KPI queries: latest dag_06 run has all 10 queries SUCCESS
  E. CSV exports: present, row count = DuckDB row count now
  F. Latest dag_06 check run of each stage has 0 errors; re-key log
  G. KPI preview per wave (info)
"""

import os
import sys

import duckdb
import pandas as pd
from sqlalchemy import create_engine, event, text

DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
EXPORT_DIR = "/opt/airflow/data/exports/inv"
STAGING_CONN = os.environ.get(
    "STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
VIEWS = ["vw_inv_stock_position", "vw_inv_expiry_risk", "vw_inv_warehouse_ops", "vw_inv_replenishment",
         "vw_inv_monthly_kpis"]
KPI_QUERIES = ["IQ1_stockout_risk_by_region_latest", "IQ2_days_of_cover_by_warehouse_latest",
               "IQ3_expiry_matrix_30_60_90_latest", "IQ4_fefo_compliance_by_warehouse_month",
               "IQ5_otif_perfect_order_by_carrier", "IQ6_expired_writeoff_by_medicine",
               "IQ7_inventory_turnover_by_warehouse_year", "IQ8_transfer_candidates_latest",
               "IQ9_shelf_life_at_receipt_by_plant", "IQ10_monthly_kpi_trend"]
EXPORTS = VIEWS + ["DimWarehouse", "DimStorageZone", "DimProductionBatch", "DimCarrier", "DimInventoryProfile",
                   "DimDeliveryProfile", "DimStockStatus", "FactReplenishment", "FactInventorySnapshot",
                   "FactStockPosition", "DimMedicine", "DimDate", "inv_query_performance_log"]
# fact -> (date that picks the medicine version, {date key: real date})
FACTS = {
    "FactInventorySnapshot": ("SnapshotDate", {"SnapshotDateSK": "SnapshotDate",
                                               "BatchExpiryDateSK": "BatchExpiryDate"}),
    "FactReplenishment": ("DispatchDate", {"DispatchDateSK": "DispatchDate",
                                           "PromisedDeliveryDateSK": "PromisedDeliveryDate",
                                           "ActualDeliveryDateSK": "ActualDeliveryDate"}),
    "FactStockPosition": ("SnapshotDate", {"SnapshotDateSK": "SnapshotDate"}),
}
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
    print("A. Objects")
    objs = con.execute("SELECT table_name, table_type FROM information_schema.tables").df()
    kinds = dict(zip(objs.table_name, objs.table_type))
    for v in VIEWS:
        res("A", f"view {v} exists", kinds.get(v) == "VIEW", kinds.get(v, "missing"))
    res("A", "table inv_query_performance_log exists", kinds.get("inv_query_performance_log") == "BASE TABLE")
    for f in FACTS:
        res("A", f"{f} exists", f in kinds)
    if any(kinds.get(v) != "VIEW" for v in VIEWS) or any(f not in kinds for f in FACTS):
        print("\nRun dag_06 first (views or facts missing).")
        con.close()
        return summary()
    waves = [w for w in ["baseline", "batch_1", "batch_2"]
             if one("SELECT COUNT(*) FROM FactInventorySnapshot WHERE SourceBatch = ?", [w])]
    print(f"  [INFO] waves in the mart: {waves}")

    # ── B ──
    print("\nB. Option B keys = Phase 1 keys of the natural values")
    for f, (mdate, dates) in FACTS.items():
        n = one(f"""
            WITH first_v AS (SELECT MedicineID, MIN(ValidFrom) AS f0 FROM DimMedicine WHERE MedicineSK <> 0 GROUP BY 1)
            SELECT COUNT(*) FROM {f} x
            LEFT JOIN DimMedicine m ON m.MedicineSK = x.MedicineSK
            LEFT JOIN first_v fv ON fv.MedicineID = x.MedicineID
            WHERE m.MedicineSK IS NULL OR m.MedicineSK = 0 OR m.MedicineID <> x.MedicineID
               OR NOT ((x.{mdate} >= m.ValidFrom AND x.{mdate} <= COALESCE(m.ValidTo, DATE '9999-12-31'))
                       OR (x.{mdate} < fv.f0 AND m.ValidFrom = fv.f0))""")
        res("B", f"{f}: MedicineSK = version of MedicineID valid on {mdate}", n == 0, f"{n:,} rows")
        for sk, dcol in dates.items():
            n = one(f"""
                SELECT COUNT(*) FROM {f} x
                LEFT JOIN DimDate d ON d.FullDate = x.{dcol} AND d.DateSK <> 0
                WHERE x.{sk} <> COALESCE(d.DateSK, 0)""")
            res("B", f"{f}: {sk} = DimDate key of {dcol} (0 if outside the calendar)", n == 0, f"{n:,} rows")
    n0 = one("SELECT COUNT(*) FROM FactInventorySnapshot WHERE BatchExpiryDateSK = 0")
    res("B", "BatchExpiryDateSK = 0 (expiry beyond DimDate, real date kept)", n0 == 0, f"{n0:,} rows", warn=True)

    # ── C ──
    print("\nC. Views reconcile with the facts, per wave")
    for w in waves:
        p = [w]
        a, b = one("SELECT COUNT(*) FROM vw_inv_stock_position WHERE SourceBatch = ?", p), \
            one("SELECT COUNT(*) FROM FactStockPosition WHERE SourceBatch = ?", p)
        res("C", f"{w}: vw_inv_stock_position rows = FactStockPosition", a == b, f"{a:,} vs {b:,}")
        a, b = one("SELECT COUNT(*) FROM vw_inv_replenishment WHERE SourceBatch = ?", p), \
            one("SELECT COUNT(*) FROM FactReplenishment WHERE SourceBatch = ?", p)
        res("C", f"{w}: vw_inv_replenishment rows = FactReplenishment", a == b, f"{a:,} vs {b:,}")
        fs = con.execute("""SELECT COUNT(*), SUM(ClosingQuantityPacks), SUM(InventoryValuePKR), SUM(AtRiskValuePKR),
                                   SUM(ExpiredValuePKR), SUM(FEFOComplianceFlag), SUM(ShippedQuantityPacks)
                            FROM FactInventorySnapshot WHERE SourceBatch = ?""", p).fetchone()
        ex = con.execute("""SELECT SUM(LotDays), SUM(ClosingQuantityPacks), SUM(InventoryValuePKR), SUM(AtRiskValuePKR),
                                   SUM(ExpiredValuePKR) FROM vw_inv_expiry_risk WHERE SourceBatch = ?""", p).fetchone()
        ok = all(abs(float(x or 0) - float(y or 0)) <= 0.5 for x, y in zip(ex, fs[:5]))
        res("C", f"{w}: vw_inv_expiry_risk lot-days, packs, value, at-risk, expired = fact", ok,
            "" if ok else f"view {ex} vs fact {fs[:5]}")
        op = con.execute("""SELECT SUM(LotDays), SUM(FEFOCompliantLotDays), SUM(ShippedQuantityPacks),
                                   SUM(InventoryValuePKR) FROM vw_inv_warehouse_ops WHERE SourceBatch = ?""", p).fetchone()
        ref = (fs[0], fs[5], fs[6], fs[2])
        ok = all(abs(float(x or 0) - float(y or 0)) <= 0.5 for x, y in zip(op, ref))
        res("C", f"{w}: vw_inv_warehouse_ops lot-days, FEFO, shipped, value = fact", ok,
            "" if ok else f"view {op} vs fact {ref}")
        mk = con.execute("SELECT SUM(LotDays), SUM(ExpiredWriteOffPKR) FROM vw_inv_monthly_kpis WHERE SourceBatch = ?",
                         p).fetchone()
        ok = abs(float(mk[0] or 0) - fs[0]) < 0.5 and abs(float(mk[1] or 0) - float(fs[4] or 0)) <= 0.5
        res("C", f"{w}: vw_inv_monthly_kpis lot-days and expired write-off = fact", ok,
            "" if ok else f"view {mk} vs fact {(fs[0], fs[4])}")
    for v in VIEWS:
        dcol = {"vw_inv_replenishment": "DispatchDate", "vw_inv_monthly_kpis": "MonthStart"}.get(v, "SnapshotDate")
        n = one(f"SELECT COUNT(*) FROM {v} WHERE SourceBatch IS NULL OR {dcol} IS NULL")
        res("C", f"{v}: SourceBatch and {dcol} never NULL", n == 0, f"{n:,} rows")
        vw = sorted(r[0] for r in con.execute(f"SELECT DISTINCT SourceBatch FROM {v}").fetchall())
        res("C", f"{v}: has every loaded wave", vw == sorted(waves), str(vw))
    for c in ["StockoutRiskPct", "OverstockPct", "FEFOCompliancePct", "OTIFPct"]:
        n = one(f"SELECT COUNT(*) FROM vw_inv_monthly_kpis WHERE {c} < 0 OR {c} > 100")
        res("C", f"vw_inv_monthly_kpis.{c} within 0..100", n == 0, f"{n:,} rows")
    n = one("SELECT COUNT(*) FROM vw_inv_stock_position WHERE DaysOfCover < 0 OR AvailableQuantityPacks < 0")
    res("C", "vw_inv_stock_position: no negative cover or stock", n == 0, f"{n:,} rows")

    # ── D ──
    print("\nD. Timed KPI queries (latest dag_06 run)")
    q = con.execute("""SELECT RunID, QueryName, Status, ExecutionTimeMs, RowsReturned, ExecutedAt
                       FROM inv_query_performance_log""").df()
    kq = q[q.QueryName.isin(KPI_QUERIES)]
    if kq.empty:
        res("D", "KPI queries logged", False, "run dag_06")
    else:
        last_run = kq.groupby("RunID").ExecutedAt.max().idxmax()
        last = kq[kq.RunID == last_run]
        res("D", "latest run has all 10 KPI queries", set(last.QueryName) == set(KPI_QUERIES),
            f"{last.QueryName.nunique()} of 10")
        bad = last[last.Status != "SUCCESS"]
        res("D", "all KPI queries SUCCESS", bad.empty, ", ".join(bad.QueryName))
        empty = last[(last.RowsReturned == 0) & (last.QueryName != "IQ6_expired_writeoff_by_medicine")]
        res("D", "every KPI query returned rows", empty.empty, ", ".join(empty.QueryName))
        print(f"  [INFO] latest run {last_run}: total {last.ExecutionTimeMs.sum():.1f} ms, "
              f"slowest {last.loc[last.ExecutionTimeMs.idxmax(), 'QueryName']} "
              f"{last.ExecutionTimeMs.max():.1f} ms; {q.RunID.nunique()} run(s) logged")
    try:
        n = int(pgq("SELECT COUNT(*) AS n FROM inv_query_performance_log").n[0])
        res("D", "Postgres inv_query_performance_log has rows (for Grafana)", n > 0, f"{n:,} rows", warn=True)
    except Exception as e:
        res("D", "Postgres inv_query_performance_log readable", False, str(e)[:150], warn=True)

    # ── E ──
    print("\nE. CSV exports")
    for t in EXPORTS:
        path = os.path.join(EXPORT_DIR, f"{t}.csv")
        if not os.path.exists(path):
            res("E", f"{t}.csv exists", False, path)
            continue
        with open(path, "rb") as fh:
            n_file = sum(1 for _ in fh) - 1
        n_db = one(f"SELECT COUNT(*) FROM {t}")
        if t == "inv_query_performance_log":       # grows every run; the file is a copy of that moment
            res("E", f"{t}.csv rows <= table rows", n_file <= n_db, f"{n_file:,} vs {n_db:,}")
        else:
            res("E", f"{t}.csv rows = DuckDB rows", n_file == n_db, f"{n_file:,} vs {n_db:,}"
                + ("" if n_file == n_db else " (re-run dag_06 to refresh the exports)"), warn=n_file != n_db)

    # ── F ──
    print("\nF. Latest dag_06 check runs and re-key log")
    try:
        m = pgq('''SELECT "RunID", "Stage", "Status", "MeasuredAt" FROM inv_dwh_check_metrics
                   WHERE LEFT("Stage", 6) = 'dag06_' ''')
        for stage in ("dag06_check_inputs", "dag06_rekey", "dag06_views", "dag06_kpi_queries", "dag06_exports"):
            st = m[m.Stage == stage]
            if st.empty:
                res("F", f"{stage} logged", False)
                continue
            last_run = st.groupby("RunID").MeasuredAt.max().idxmax()
            last = st[st.RunID == last_run]
            n_fail = int((last.Status == "FAIL").sum())
            res("F", f"latest {stage}: 0 errors", n_fail == 0,
                f"{int((last.Status == 'WARN').sum())} warnings, {n_fail} errors")
        rk = pgq('''SELECT "RunID", "Object", "Column", "RowsUpdated", "MeasuredAt" FROM inv_rekey_metrics''')
        if rk.empty:
            res("F", "re-key log has rows", False)
        else:
            res("F", "re-key log has rows", True, f"{rk.RunID.nunique()} run(s)")
            last_run = rk.groupby("RunID").MeasuredAt.max().idxmax()
            last = rk[rk.RunID == last_run].groupby("Object").RowsUpdated.sum().to_dict()
            print(f"  [INFO] latest re-key run: rows updated per column summed by fact {last}")
    except Exception as e:
        res("F", "dag_06 metrics tables readable", False, str(e)[:200])

    # ── G ──
    print("\nG. KPI preview at each wave's latest date (info)")
    for w in waves:
        d = one("SELECT MAX(SnapshotDate) FROM FactStockPosition WHERE SourceBatch = ?", [w])
        k = con.execute("""SELECT COUNT(*), ROUND(100.0 * SUM(StockoutRiskFlag) / COUNT(*), 1),
                                  ROUND(100.0 * SUM(OverstockFlag) / COUNT(*), 1), ROUND(SUM(InventoryValuePKR) / 1e6, 1)
                           FROM vw_inv_stock_position WHERE SourceBatch = ? AND SnapshotDate = ?""", [w, d]).fetchone()
        r = con.execute("""SELECT ROUND(SUM(AtRiskValuePKR) / 1e6, 2) FROM vw_inv_expiry_risk
                           WHERE SourceBatch = ? AND SnapshotDate = ?""", [w, d]).fetchone()[0]
        o = con.execute("SELECT ROUND(100.0 * AVG(OTIFLine), 1) FROM vw_inv_replenishment WHERE SourceBatch = ?",
                        [w]).fetchone()[0]
        print(f"  [INFO] {w:9s} {d}: {k[0]} positions, stockout risk {k[1]}%, overstock {k[2]}%, "
              f"stock PKR {k[3]}M, at-risk PKR {r}M, OTIF {o}%")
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
