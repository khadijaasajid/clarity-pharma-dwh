"""
verify_inv_chain.py - read-only check of the step 5 chain
=========================================================
dag_03 (SDI) -> dag_04 -> dag_05 -> dag_06, behind the Airflow Variable run_inv.
Reads the Airflow metadata DB and the files only. Changes nothing.

    docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_inv_chain.py

Exit code 0 = PASS (warnings allowed), 1 = at least one FAIL.

Sections:
  A. Set-up: switch value, all DAG files load without import errors, the new
     tasks are wired in the right place (dag_03, dag_04, dag_05)
  B. Latest chain per wave: dag_04 -> dag_05 -> dag_06 all succeeded, in order,
     and dag_03's trigger task succeeded
  C. data/inv/<wave> exists for every wave in INV staging
Run verify_dag06.py afterwards to check the mart itself.
"""

import os
import sys

DAGS_DIR = "/opt/airflow/dags"
DATA_DIR = "/opt/airflow/data"
WAVES = ["baseline", "batch_1", "batch_2"]
CHAIN = ["dag_04_inv_ingestion", "dag_05_inv_transform", "dag_06_inv_rekey_kpis"]
RESULTS = []


def res(section, name, ok, detail="", warn=False):
    status = "PASS" if ok else ("WARN" if warn else "FAIL")
    RESULTS.append((section, name, status, str(detail)))
    print(f"  [{status}] {name}{' | ' + str(detail) if detail != '' else ''}")


def main():
    from airflow.models import DagBag, DagRun, Variable
    from airflow.utils.state import DagRunState

    # ── A ──
    print("A. Set-up")
    switch = str(Variable.get("run_inv", default_var="(not set = off)")).strip().lower()
    on = switch in ("true", "1", "yes", "on")
    print(f"  [INFO] run_inv = {switch!r} -> chain is {'ON' if on else 'OFF'}")
    bag = DagBag(dag_folder=DAGS_DIR, include_examples=False)
    for f, err in bag.import_errors.items():
        res("A", f"loads without errors: {os.path.basename(f)}", False, str(err).strip().splitlines()[-1][:200])
    need = ["dag_03_query_layer"] + CHAIN
    for d in need:
        res("A", f"{d} loaded", d in bag.dags)
    if all(d in bag.dags for d in need):
        d3, d4, d5 = (bag.dags[d] for d in need[:3])
        t = d3.task_dict.get("trigger_inventory_chain")
        res("A", "dag_03 has trigger_inventory_chain after export_csvs",
            t is not None and "export_csvs" in t.upstream_task_ids,
            "paste the snippet at the end of dag_03_query_layer.py" if t is None else "")
        if t is not None:
            res("A", "dag_03 trigger task is the last task", not t.downstream_task_ids)
        res("A", "dag_04 starts with prepare_inv_folder",
            "prepare_inv_folder" in d4.task_dict and not d4.task_dict["prepare_inv_folder"].upstream_task_ids)
        res("A", "dag_04 ends with trigger_dag_05",
            "trigger_dag_05" in d4.task_dict and not d4.task_dict["trigger_dag_05"].downstream_task_ids)
        res("A", "dag_05 ends with trigger_dag_06",
            "trigger_dag_06" in d5.task_dict and not d5.task_dict["trigger_dag_06"].downstream_task_ids)
    sys.path[:0] = [DAGS_DIR, "/opt/airflow/scripts"]
    for m, home in (("inv_chain", "dags"), ("build_inv_sources", "scripts"), ("inv_source_checks", "scripts")):
        try:
            mod = __import__(m)
            res("A", f"{home}/{m}.py importable", True, os.path.dirname(mod.__file__))
        except Exception as e:
            res("A", f"{home}/{m}.py importable", False, str(e)[:150])

    # ── B ──
    print("\nB. Latest chain run per wave")
    any_chain = False
    for w in WAVES:
        runs = {d: sorted([r for r in DagRun.find(dag_id=d) if r.run_id.startswith(f"inv_chain__{w}__")],
                          key=lambda r: r.execution_date) for d in CHAIN}
        if not runs[CHAIN[0]]:
            print(f"  [INFO] {w}: no chain run yet")
            continue
        any_chain = True
        prev_trigger = None     # trigger task of the previous DAG run (its last task)
        for d in CHAIN:
            if not runs[d]:
                res("B", f"{w}: {d} chain run exists", False, "the chain stopped before it (see the previous DAG)")
                break
            r = runs[d][-1]
            ok = r.state == DagRunState.SUCCESS
            res("B", f"{w}: latest {d} = success", ok, f"{r.run_id}, {r.state}",
                warn=r.state in (DagRunState.RUNNING, DagRunState.QUEUED))
            # The previous DAG's last task starts this run, so this run begins a few
            # seconds BEFORE the previous run is marked finished. The right order
            # check is: started after the previous DAG's trigger task started,
            # i.e. after all of its loading and checks were done.
            if prev_trigger is not None and r.start_date:
                res("B", f"{w}: {d} started only after the previous DAG's work was done",
                    prev_trigger.start_date is not None and r.start_date >= prev_trigger.start_date,
                    f"previous trigger task {prev_trigger.state}")
            nxt = {"dag_04_inv_ingestion": "trigger_dag_05", "dag_05_inv_transform": "trigger_dag_06"}.get(d)
            prev_trigger = r.get_task_instance(nxt) if nxt else None
            if not ok:
                break
    if on and not any_chain:
        res("B", "chain has run at least once", False, "switch is on: run a wave through dag_03, "
            "or trigger dag_04 with {\"batch_folder\": \"<wave>\", \"chain\": true}", warn=True)
    d3_runs = sorted(DagRun.find(dag_id="dag_03_query_layer"), key=lambda r: r.execution_date)
    if d3_runs:
        last = d3_runs[-1]
        ti = last.get_task_instance("trigger_inventory_chain")
        if ti is None:
            res("B", "latest dag_03 run has the trigger task", False,
                "it ran before the snippet was added; the next wave will have it", warn=True)
        else:
            res("B", "latest dag_03 trigger_inventory_chain succeeded", ti.state == "success",
                f"{last.run_id}: {ti.state}", warn=ti.state in ("running", "queued", None))

    # ── C ──
    print("\nC. data/inv folders")
    for w in WAVES:
        raw = os.path.isdir(os.path.join(DATA_DIR, w))
        inv = os.path.isdir(os.path.join(DATA_DIR, "inv", w))
        if raw or inv:
            res("C", f"data/inv/{w} exists", inv, "built by dag_04 prepare_inv_folder when missing" if not inv else "",
                warn=not inv)
            if inv:
                left = [p for p in os.listdir(os.path.join(DATA_DIR, "inv")) if p.startswith(f"_tmp_{w}_")]
                res("C", f"no half-built temp folder for {w}", not left, ", ".join(left), warn=True)
    return summary()


def summary():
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
