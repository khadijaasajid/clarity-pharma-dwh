"""
Verify dag_04 (INV ingestion) - READ ONLY
=========================================
Confirms that every wave was generated, rebuilt and fully loaded into staging.
The database session is opened READ ONLY, so this script cannot change anything.
It writes no files.

Run from PowerShell (repo folder):
    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag04.py

Exit code 0 = all PASS (warnings allowed), 1 = at least one FAIL.

Sections:
  A. Source files: dag_00 batch folders, data/inv/<wave> built, fix + check metrics
  B. Staging tables exist
  C. Per wave and table: staging rows = file rows (minus rejected), grand totals
  D. No duplicate keys, no unknown waves, key columns not null
  E. rejected_rows summary for the INV tables
  F. Column sums staging = file, per wave and table
  G. FKs and cross-file consistency inside staging
  H. Metrics tables: latest source / load / staging checks per wave have 0 FAIL
  I. Airflow: dag_04 run states (via the airflow CLI, read only)
"""

import json
import os
import subprocess
import sys

import pandas as pd
from sqlalchemy import create_engine, event, text

DATA_DIR = "/opt/airflow/data"
INV_DIR = os.path.join(DATA_DIR, "inv")
DAGS_DIR = "/opt/airflow/dags"
SCRIPTS_DIR = "/opt/airflow/scripts"
STAGING_CONN = os.environ.get(
    "STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
WAVES = ["baseline", "batch_1", "batch_2"]
EXPECTED_TOTALS = {"inv_manufacturing": 801, "inv_deliveries": 1439, "inv_warehouse_snapshot": 160184}
EXPECTED_PER_WAVE = {
    "inv_manufacturing": {"baseline": 561, "batch_1": 120, "batch_2": 120},
    "inv_deliveries": {"baseline": 999, "batch_1": 220, "batch_2": 220},
    "inv_warehouse_snapshot": {"baseline": 112184, "batch_1": 24000, "batch_2": 24000},
}

for p in (DAGS_DIR, SCRIPTS_DIR):
    if p not in sys.path:
        sys.path.insert(0, p)
# Reuse dag_04's own table specs and readers, so the comparison uses the same rules
import dag_04_inv_ingestion as d4  # noqa: E402

RESULTS = []


def res(section, name, ok, detail="", warn=False):
    status = "PASS" if ok else ("WARN" if warn else "FAIL")
    RESULTS.append((section, name, status, detail))
    print(f"  [{status}] {name}{' | ' + str(detail) if detail else ''}")


def main():
    engine = create_engine(STAGING_CONN)

    @event.listens_for(engine, "connect")
    def _read_only(dbapi_con, _):
        cur = dbapi_con.cursor()
        cur.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
        cur.close()

    def q(sql, **p):
        return pd.read_sql(text(sql), engine, params=p)

    def scalar(sql, **p):
        v = q(sql, **p).iloc[0, 0]
        return 0 if v is None else v

    # ── A. Source files ────────────────────────
    print("\nA. Source files")
    for w in ("batch_1", "batch_2"):
        for stem in ("02_manufacturing_data", "03_manufacturer_delivery_data", "04_warehouse_data"):
            found = any(os.path.exists(os.path.join(DATA_DIR, w, stem + e)) for e in (".xlsx", ".csv"))
            res("A", f"dag_00 output {w}/{stem}", found)
    file_rows = {}
    for w in WAVES:
        for t, spec in d4.TABLES.items():
            p = d4.resolve_filepath(w, spec["stem"])
            res("A", f"inv/{w}/{spec['stem']} exists", p is not None)
            if p:
                file_rows[(t, w)] = (p, d4.read_source(p, spec))
    for name in ("inv_fix_metrics.csv", "inv_source_check_metrics.csv"):
        path = os.path.join(DATA_DIR, "exports", name)
        res("A", f"exports/{name} exists", os.path.exists(path), warn=True)
    sc_path = os.path.join(DATA_DIR, "exports", "inv_source_check_metrics.csv")
    if os.path.exists(sc_path):
        sc = pd.read_csv(sc_path, low_memory=False)
        for w in WAVES:
            sub = sc[sc.Wave == w]
            if sub.empty:
                res("A", f"source checks ran for {w}", False)
                continue
            last = sub[sub.RunID == sub.RunID.max()]
            n_fail = int((last.Status == "FAIL").sum())
            res("A", f"latest source checks {w}: 0 errors", n_fail == 0,
                f"{int((last.Status == 'PASS').sum())} passed, {int((last.Status == 'WARN').sum())} warnings, {n_fail} errors")

    # ── B. Tables exist ────────────────────────
    print("\nB. Staging tables")
    existing = set(q("SELECT table_name FROM information_schema.tables WHERE table_schema='public'").table_name)
    for t in d4.TABLES:
        res("B", f"public.{t} exists", t in existing)
    if not all(t in existing for t in d4.TABLES):
        return summary()

    # rejected rows per table / wave
    has_rej = "rejected_rows" in existing
    rej = pd.DataFrame(columns=["TableName", "BatchFolder", "n"])
    if has_rej:
        rej = q('SELECT "TableName", "BatchFolder", COUNT(*) AS n FROM rejected_rows '
                "WHERE \"TableName\" IN ('inv_manufacturing', 'inv_deliveries', 'inv_warehouse_snapshot') "
                "GROUP BY 1, 2")

    def n_rej(t, w):
        m = rej[(rej.TableName == t) & (rej.BatchFolder == w)]
        return int(m.n.sum()) if len(m) else 0

    # ── C. Row counts ──────────────────────────
    print("\nC. Row counts (staging vs files)")
    for t in d4.TABLES:
        counts = q(f'SELECT "SourceBatch" AS w, COUNT(*) AS n FROM public.{t} GROUP BY 1').set_index("w").n
        for w in WAVES:
            n_db = int(counts.get(w, 0))
            n_file = len(file_rows[(t, w)][1]) if (t, w) in file_rows else None
            r = n_rej(t, w)
            ok = n_file is not None and n_db + r == n_file and n_db > 0
            res("C", f"{t} {w}: staging + rejected = file", ok,
                f"staging {n_db:,}, rejected {r:,}, file {n_file if n_file is None else format(n_file, ',')}")
            exp = EXPECTED_PER_WAVE[t][w]
            res("C", f"{t} {w}: expected {exp:,}", n_db == exp, f"got {n_db:,}", warn=True)
        total = int(counts.sum())
        res("C", f"{t} total = {EXPECTED_TOTALS[t]:,}", total == EXPECTED_TOTALS[t], f"got {total:,}")

    # ── D. Duplicates / unknown waves / nulls ──
    print("\nD. Keys and nulls")
    for t, spec in d4.TABLES.items():
        pk = ", ".join(f'"{c}"' for c in spec["pk"])
        dups = scalar(f"SELECT COUNT(*) FROM (SELECT {pk} FROM public.{t} GROUP BY {pk} HAVING COUNT(*)>1) x")
        res("D", f"{t}: no duplicate {'+'.join(spec['pk'])}", dups == 0, f"{dups} duplicates")
        unknown = scalar(f'SELECT COUNT(*) FROM public.{t} WHERE "SourceBatch" NOT IN '
                         "('baseline','batch_1','batch_2') OR \"SourceBatch\" IS NULL")
        res("D", f"{t}: only known waves", unknown == 0, f"{unknown} rows")
        nn = " + ".join(f'SUM(CASE WHEN "{c}" IS NULL THEN 1 ELSE 0 END)' for c in spec["not_null"])
        n_null = scalar(f"SELECT COALESCE({nn},0) FROM public.{t}")
        res("D", f"{t}: key columns not null", n_null == 0, f"{n_null} nulls")
        runs = q(f'SELECT "SourceBatch" AS w, COUNT(DISTINCT "LoadRunID") AS r FROM public.{t} GROUP BY 1')
        res("D", f"{t}: each wave inserted by one run", (runs.r == 1).all(),
            ", ".join(f"{a}:{b}" for a, b in zip(runs.w, runs.r)), warn=True)

    # ── E. Rejected rows ───────────────────────
    print("\nE. rejected_rows (INV tables)")
    total_rej = int(rej.n.sum()) if len(rej) else 0
    res("E", "no INV rows rejected", total_rej == 0,
        "; ".join(f"{a} {b}: {c}" for a, b, c in rej.itertuples(index=False)) or "0 rows", warn=True)

    # ── F. Sums ────────────────────────────────
    print("\nF. Column sums (staging vs file)")
    for t, spec in d4.TABLES.items():
        cols = [c for c in spec["ints"] + spec["nums"] if c not in spec["pk"]]
        sums_sql = ", ".join(f'COALESCE(SUM("{c}"),0) AS "{c}"' for c in cols)
        db = q(f'SELECT "SourceBatch" AS w, {sums_sql} FROM public.{t} GROUP BY 1').set_index("w")
        for w in WAVES:
            if (t, w) not in file_rows or w not in db.index:
                res("F", f"{t} {w}: sums", False, "missing in file or staging")
                continue
            std, _ = d4.standardise(file_rows[(t, w)][1], spec)
            bad = []
            for c in cols:
                f_sum = float(pd.to_numeric(std[c], errors="coerce").fillna(0).sum())
                d_sum = float(db.loc[w, c])
                if abs(f_sum - d_sum) > max(0.01, 1e-6 * abs(f_sum)):
                    bad.append(f"{c} file {f_sum:,.2f} vs staging {d_sum:,.2f}")
            res("F", f"{t} {w}: {len(cols)} column sums match", not bad, "; ".join(bad[:3]),
                warn=bool(bad) and n_rej(t, w) > 0)

    # ── G. FKs and consistency ─────────────────
    print("\nG. Foreign keys and consistency (all waves)")
    checks = {
        "03 batch exists in 02": '''SELECT COUNT(*) FROM inv_deliveries d LEFT JOIN inv_manufacturing m
            USING ("ProductionBatchID") WHERE m."ProductionBatchID" IS NULL''',
        "04 batch exists in 02": '''SELECT COUNT(*) FROM inv_warehouse_snapshot s LEFT JOIN inv_manufacturing m
            USING ("ProductionBatchID") WHERE m."ProductionBatchID" IS NULL''',
        "04 shipment line exists in 03": '''SELECT COUNT(*) FROM inv_warehouse_snapshot s LEFT JOIN inv_deliveries d
            ON d."ShipmentID"=s."InboundShipmentID" AND d."ShipmentLineNumber"=s."InboundShipmentLineNumber"
            WHERE d."ShipmentID" IS NULL''',
        "04 medicine = batch medicine": '''SELECT COUNT(*) FROM inv_warehouse_snapshot s JOIN inv_manufacturing m
            USING ("ProductionBatchID") WHERE s."MedicineID" <> m."MedicineID"''',
        "04 expiry = batch expiry": '''SELECT COUNT(*) FROM inv_warehouse_snapshot s JOIN inv_manufacturing m
            USING ("ProductionBatchID") WHERE s."BatchExpiryDate" <> m."ExpiryDate"''',
        "04 warehouse = shipment destination": '''SELECT COUNT(*) FROM inv_warehouse_snapshot s JOIN inv_deliveries d
            ON d."ShipmentID"=s."InboundShipmentID" AND d."ShipmentLineNumber"=s."InboundShipmentLineNumber"
            WHERE s."WarehouseID" <> d."DestinationWarehouseID"''',
        "03 medicine = batch medicine": '''SELECT COUNT(*) FROM inv_deliveries d JOIN inv_manufacturing m
            USING ("ProductionBatchID") WHERE d."MedicineID" <> m."MedicineID"''',
        "03 dispatched after batch release": '''SELECT COUNT(*) FROM inv_deliveries d JOIN inv_manufacturing m
            USING ("ProductionBatchID") WHERE d."DispatchDate" < m."BatchReleaseDate"''',
        "one batch per lot": '''SELECT COUNT(*) FROM (SELECT "WarehouseLotID" FROM inv_warehouse_snapshot
            GROUP BY 1 HAVING COUNT(DISTINCT "ProductionBatchID") > 1) x''',
        "snapshot dates not shared between waves": '''SELECT COUNT(*) FROM (SELECT "SnapshotDate"
            FROM inv_warehouse_snapshot GROUP BY 1 HAVING COUNT(DISTINCT "SourceBatch") > 1) x''',
    }
    for name, sql in checks.items():
        n = scalar(sql)
        res("G", name, n == 0, f"{n:,} rows")
    if "master_data" in existing:
        n = scalar('''SELECT COUNT(*) FROM inv_warehouse_snapshot s WHERE NOT EXISTS
            (SELECT 1 FROM master_data md WHERE md."MedicineID" = s."MedicineID")''')
        res("G", "04 medicine exists in Phase 1 master_data", n == 0, f"{n:,} rows")
    rng = q('SELECT "SourceBatch" AS w, MIN("SnapshotDate") AS lo, MAX("SnapshotDate") AS hi, '
            'COUNT(DISTINCT "SnapshotDate") AS days FROM inv_warehouse_snapshot GROUP BY 1 ORDER BY 2')
    for r in rng.itertuples(index=False):
        print(f"  [INFO] {r.w}: snapshots {r.lo} to {r.hi}, {r.days} days")

    # ── H. Metrics tables ──────────────────────
    print("\nH. Metrics written by dag_04")
    for mt in ("inv_source_check_metrics", "inv_load_reconciliation", "inv_staging_check_metrics"):
        res("H", f"public.{mt} exists", mt in existing)
    if "inv_staging_check_metrics" in existing:
        m = q('SELECT "RunID", "Wave", "Stage", "Status", "MeasuredAt" FROM inv_staging_check_metrics')
        for w in WAVES:
            sub = m[m.Wave == w]
            if sub.empty:
                res("H", f"staging checks logged for {w}", False)
                continue
            for stage in ("prepare_staging", "load", "post_load"):
                st = sub[sub.Stage == stage]
                if st.empty:
                    res("H", f"{w} {stage} logged", False)
                    continue
                last_run = st.groupby("RunID").MeasuredAt.max().idxmax()   # most recent run
                last = st[st.RunID == last_run]
                n_fail = int((last.Status == "FAIL").sum())
                res("H", f"{w} latest {stage}: 0 errors", n_fail == 0,
                    f"run {last_run}: {int((last.Status == 'PASS').sum())} passed, "
                    f"{int((last.Status == 'WARN').sum())} warnings, {n_fail} errors")
    if "inv_load_reconciliation" in existing:
        rc = q('SELECT "Wave", "TableName", SUM("RowsInserted") AS ins, SUM("RowsRejected") AS rej, '
               'COUNT(*) AS runs FROM inv_load_reconciliation GROUP BY 1, 2 ORDER BY 1, 2')
        for r in rc.itertuples(index=False):
            print(f"  [INFO] {r.Wave:9s} {r.TableName:24s} inserted {int(r.ins):>8,} over {r.runs} run(s), rejected {int(r.rej):,}")

    # ── I. Airflow run states ──────────────────
    print("\nI. Airflow runs of dag_04_inv_ingestion")
    try:
        out = subprocess.run(["airflow", "dags", "list-runs", "-d", "dag_04_inv_ingestion", "-o", "json"],
                             capture_output=True, text=True, timeout=120)
        runs = json.loads(out.stdout[out.stdout.find("["):]) if "[" in out.stdout else []
        states = pd.Series([r.get("state") for r in runs]).value_counts().to_dict()
        res("I", "dag_04 has successful runs", states.get("success", 0) >= 3, f"states: {states}", warn=True)
        for r in runs[:6]:
            print(f"  [INFO] {r.get('run_id')}: {r.get('state')} ({r.get('start_date')})")
        res("I", "no dag_04 run still running", states.get("running", 0) + states.get("queued", 0) == 0,
            f"states: {states}", warn=True)
    except Exception as e:
        res("I", "airflow CLI available", False, str(e)[:200], warn=True)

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
