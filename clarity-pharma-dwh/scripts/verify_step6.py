"""
verify_step6.py - read-only check of step 6
===========================================
Daily snapshot extraction (dag_04_inv_daily_extract), the partitioned Parquet
export (dag_06 export_parquet) and the inventory file sizes for Grafana.
Reads the Airflow metadata DB, DuckDB (read-only), Postgres and the files. Changes nothing.

    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_step6.py

Exit code 0 = PASS (warnings allowed), 1 = at least one FAIL.

Sections:
  A. DAG set-up: daily DAG is @daily with catchup off, dag_06 ends with export_parquet
  B. Latest daily run: what it picked, the dag_04 run it started and the chain after it
  C. Parquet export: rows / months / dates equal the DuckDB facts, no leftover temp folders
  D. inv_load_reconciliation has a file size on every row (Grafana Size (MB))
"""

import os
import sys

DAGS_DIR = "/opt/airflow/dags"
DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
PARQUET_DIR = "/opt/airflow/data/exports/inv/parquet"
STAGING_CONN = os.environ.get("STAGING_DB_CONN",
                              "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
DAILY = "dag_04_inv_daily_extract"
FACTS = ["FactInventorySnapshot", "FactStockPosition"]
RESULTS = []


def res(section, name, ok, detail="", warn=False):
    status = "PASS" if ok else ("WARN" if warn else "FAIL")
    RESULTS.append((section, name, status, str(detail)))
    print(f"  [{status}] {name}{' | ' + str(detail) if detail != '' else ''}")


def section_a():
    from airflow.models import DagBag
    print("A. DAG set-up")
    bag = DagBag(dag_folder=DAGS_DIR, include_examples=False)
    for f, err in bag.import_errors.items():
        res("A", f"loads without errors: {os.path.basename(f)}", False, str(err).strip().splitlines()[-1][:200])
    d = bag.dags.get(DAILY)
    res("A", f"{DAILY} loaded", d is not None, "copy dags/dag_04_inv_daily.py" if d is None else "")
    if d is not None:
        res("A", "daily DAG schedule is @daily", str(d.schedule_interval) == "@daily", d.schedule_interval)
        res("A", "daily DAG catchup is off", d.catchup is False)
        res("A", "daily DAG tasks: pick_wave -> trigger_dag_04",
            [t.task_id for t in d.topological_sort()] == ["pick_wave", "trigger_dag_04"])
    d6 = bag.dags.get("dag_06_inv_rekey_kpis")
    if d6 is not None:
        t = d6.task_dict.get("export_parquet")
        res("A", "dag_06 has export_parquet after export_csvs",
            t is not None and "export_csvs" in t.upstream_task_ids and not t.downstream_task_ids,
            "copy the step 6 dag_06_inv_rekey_kpis.py" if t is None else "")
    from airflow.models import DagModel
    dm = DagModel.get_dagmodel(DAILY)
    if dm is not None:
        res("A", "daily DAG is not paused", not dm.is_paused, "unpause it in the Airflow UI", warn=True)


def section_b():
    from airflow.models import DagRun
    from airflow.utils.state import DagRunState
    print("\nB. Latest daily run")
    runs = sorted(DagRun.find(dag_id=DAILY), key=lambda r: r.execution_date)
    if not runs:
        res("B", "daily DAG has run at least once", False,
            f"trigger it: airflow dags trigger {DAILY}", warn=True)
        return
    r = runs[-1]
    res("B", f"latest daily run = success ({len(runs)} runs so far)", r.state == DagRunState.SUCCESS,
        f"{r.run_id}, {r.state}", warn=r.state in (DagRunState.RUNNING, DagRunState.QUEUED))
    pick = r.get_task_instance("pick_wave")
    trig = r.get_task_instance("trigger_dag_04")
    if trig is not None and trig.state == "skipped":
        print("  [INFO] pick_wave skipped this day (SDI or inventory was busy, or no wave yet); see its log")
        return
    wave = pick.xcom_pull(task_ids="pick_wave", key="wave") if pick is not None else None
    started = trig.xcom_pull(task_ids="trigger_dag_04") if trig is not None else None
    print(f"  [INFO] picked wave: {wave}, started dag_04 run: {started}")
    if not started:
        res("B", "daily run started a dag_04 run", False, "check the trigger_dag_04 log",
            warn=r.state != DagRunState.SUCCESS)
        return
    d4 = DagRun.find(dag_id="dag_04_inv_ingestion", run_id=started)
    if not d4:
        res("B", "dag_04 run from the daily DAG exists", False, started)
        return
    d4 = d4[0]
    res("B", "dag_04 run from the daily DAG = success", d4.state == DagRunState.SUCCESS, f"{d4.run_id}, {d4.state}",
        warn=d4.state in (DagRunState.RUNNING, DagRunState.QUEUED))
    if not (d4.conf or {}).get("chain"):
        print("  [INFO] run_inv was off for that run, so dag_05 / dag_06 were not meant to follow")
        return
    prev_start = d4.start_date
    for dag_id in ("dag_05_inv_transform", "dag_06_inv_rekey_kpis"):
        nxt = sorted([x for x in DagRun.find(dag_id=dag_id)
                      if x.run_id.startswith(f"inv_chain__{wave}__") and prev_start and x.start_date
                      and x.start_date >= prev_start], key=lambda x: x.start_date)
        if not nxt:
            res("B", f"{dag_id} followed the daily dag_04 run", False, "chain stopped before it",
                warn=d4.state != DagRunState.SUCCESS)
            return
        x = nxt[0]
        res("B", f"{dag_id} followed and = success", x.state == DagRunState.SUCCESS, f"{x.run_id}, {x.state}",
            warn=x.state in (DagRunState.RUNNING, DagRunState.QUEUED))
        prev_start = x.start_date
    last6 = sorted(DagRun.find(dag_id="dag_06_inv_rekey_kpis"), key=lambda x: x.execution_date)
    if last6:
        ti = last6[-1].get_task_instance("export_parquet")
        res("B", "latest dag_06 export_parquet = success", ti is not None and ti.state == "success",
            f"{last6[-1].run_id}: {ti.state if ti else 'no such task (old dag_06?)'}",
            warn=ti is not None and ti.state in ("running", "queued", None))


def section_c():
    import duckdb
    print("\nC. Parquet export (partitioned by snapshot month)")
    if not os.path.isdir(PARQUET_DIR):
        res("C", "parquet folder exists", False, f"{PARQUET_DIR} missing: run dag_06")
        return
    left = [d for d in os.listdir(PARQUET_DIR) if d.startswith("_tmp_") or d.endswith("_previous")]
    res("C", "no leftover temp / previous folders", not left,
        (", ".join(left) + " (the next dag_06 run removes them)") if left else "", warn=True)
    try:
        con = duckdb.connect(DUCKDB_PATH, read_only=True)
    except Exception as e:
        res("C", "DuckDB opened read-only", False, f"{e} (a DAG is writing; try again when it is done)", warn=True)
        return
    mem = duckdb.connect()
    for t in FACTS:
        folder = os.path.join(PARQUET_DIR, t)
        if not os.path.isdir(folder):
            res("C", f"{t}: folder exists", False, folder)
            continue
        src = con.execute(f"""SELECT COUNT(*), COUNT(DISTINCT (year(SnapshotDate), month(SnapshotDate))),
                                     MIN(SnapshotDate), MAX(SnapshotDate) FROM {t}""").fetchone()
        glob = os.path.join(folder, "**", "*.parquet").replace("\\", "/")
        got = mem.execute(f"""SELECT COUNT(*), COUNT(DISTINCT (SnapshotYear, SnapshotMonth)),
                                     MIN(SnapshotDate), MAX(SnapshotDate),
                                     SUM(CASE WHEN year(SnapshotDate) <> SnapshotYear
                                               OR month(SnapshotDate) <> SnapshotMonth THEN 1 ELSE 0 END)
                              FROM read_parquet('{glob}', hive_partitioning = true)""").fetchone()
        dirs = [d for d in os.listdir(folder) if d.startswith("SnapshotYear=")]
        bad_names = [d for d in dirs if not d.split("=", 1)[1].isdigit()]
        n_files = sum(len([f for f in fs if f.endswith(".parquet")]) for _, _, fs in os.walk(folder))
        print(f"  [INFO] {t}: {n_files} files in {len(dirs)} year folders")
        # export older than the mart (a load after the last dag_06 run) = warning; anything else = fail
        stale = got[3] is not None and src[3] is not None and got[3] < src[3]
        hint = " (export is older than the latest load: run dag_06)" if stale else ""
        res("C", f"{t}: rows = DuckDB rows", got[0] == src[0], f"parquet {got[0]:,} vs DuckDB {src[0]:,}{hint}",
            warn=stale)
        res("C", f"{t}: one folder per snapshot month", got[1] == src[1], f"{got[1]} vs {src[1]} months{hint}",
            warn=stale)
        res("C", f"{t}: every row in its own month folder", (got[4] or 0) == 0, got[4] or 0)
        res("C", f"{t}: same first / last SnapshotDate", (got[2], got[3]) == (src[2], src[3]),
            f"{got[2]} .. {got[3]} vs {src[2]} .. {src[3]}", warn=stale)
        res("C", f"{t}: folders named SnapshotYear=YYYY/SnapshotMonth=M", not bad_names, ", ".join(bad_names))
        plan = mem.execute(f"""EXPLAIN SELECT COUNT(*) FROM read_parquet('{glob}', hive_partitioning = true)
                               WHERE SnapshotYear = 2026 AND SnapshotMonth = 7""").fetchall()
        res("C", f"{t}: a one-month query filters by folder (partition pruning)",
            "File Filters" in str(plan), "", warn=True)
    con.close()


def section_d():
    from sqlalchemy import create_engine, text
    print("\nD. File size for Grafana")
    with create_engine(STAGING_CONN).connect() as c:
        has = c.execute(text("SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND "
                             "table_name = 'inv_load_reconciliation' AND column_name = 'FileSizeMB'")).scalar()
        res("D", "inv_load_reconciliation has FileSizeMB", bool(has),
            "run scripts/backfill_inv_file_sizes.py --apply" if not has else "", warn=True)
        if has:
            n, nulls = c.execute(text('SELECT COUNT(*), COUNT(*) - COUNT("FileSizeMB") '
                                      "FROM inv_load_reconciliation")).fetchone()
            res("D", "every load row has a file size", nulls == 0, f"{nulls} of {n} empty"
                + (": run scripts/backfill_inv_file_sizes.py --apply" if nulls else ""), warn=True)


def main():
    for f in (section_a, section_b, section_c, section_d):
        try:
            f()
        except Exception as e:
            res(f.__name__[-1].upper(), f"{f.__name__} ran", False, f"{type(e).__name__}: {e}"[:300])
    n_fail = sum(r[2] == "FAIL" for r in RESULTS)
    n_warn = sum(r[2] == "WARN" for r in RESULTS)
    print("\n" + "=" * 70)
    print(f"RESULT: {'FAIL' if n_fail else 'PASS'}  ({len(RESULTS) - n_fail - n_warn} passed, "
          f"{n_warn} warnings, {n_fail} failed)")
    for s, n, st, d in RESULTS:
        if st != "PASS":
            print(f"  {st}: [{s}] {n} {('| ' + d) if d else ''}")
    print("=" * 70)
    return 1 if n_fail else 0


if __name__ == "__main__":
    sys.exit(main())
