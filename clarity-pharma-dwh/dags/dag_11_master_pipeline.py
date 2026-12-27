"""
DAG 11 - Master pipeline: sales, inventory, cold chain and 360 in one run
=========================================================================
Bonus phase. Starts the existing DAGs in the right order and waits for each one.
It contains no data logic of its own: all loading stays in dag_01 to dag_10.

    check_ready
      ─► sales       wait_until_free ► start ► dag_01 ► dag_02 ► dag_03
      ─► inventory   wait_for_sales ► (dag_06) ► dag_04 ► dag_05 ► dag_06
      ─► cold_chain  wait_for_inventory ► dag_08 ► dag_09
      ─► view_360    wait_for_all_marts ► dag_10
      ─► report

What each part does
  sales       A new wave (files in data/<wave>, not in staging yet) is loaded with
              dag_01, which starts dag_02 and dag_03 itself. No new wave, but the
              warehouse is behind staging: only dag_02 and dag_03. Nothing new: the
              part is skipped (pink), because dag_02 drops and rebuilds the sales
              tables and there is no reason to do that without new data.
              To rebuild anyway, tick rebuild_sales when you trigger the DAG.
  inventory   Loads the oldest wave that sales has and inventory staging has not. If
              there is none, the newest wave again: 0 new rows, fresh views and files.
              If dag_02 has run since the last dag_06, dag_06 goes first, because
              dag_02 can change the medicine keys and dag_05 would stop on that.
  cold_chain  Takes what dag_07 has streamed so far. It never waits for the stream.
  view_360    dag_10.
  One run loads at most one new wave per mart. Two new waves need two runs.

Dependency sensors: every part first waits until no other run of dag_00 to dag_10 is
busy (dag_07 may stream on, it only writes to PostgreSQL), and checks that the newest
run of each DAG it builds on succeeded. Sensors use mode "reschedule", so they do not
hold a worker while waiting.

Retries: every task in dag_01 to dag_10 already retries once by itself. If a DAG
still fails, the master resumes it up to 2 more times, FROM THE FAILED TASK, so
finished tasks are not repeated. dag_01 is the exception: it appends rows, so the
master never resumes it.
After you have fixed a problem: click the red wait_dag_.. task and choose Clear. The
master then resumes that DAG and carries on.

Late warnings (SLA): each part has a time limit in minutes (LIMITS below). When a
part goes over it, the run goes on and the warning shows up in four places:
  * the task log, and the note on the DAG run (Grid view)
  * Browse > SLA Misses in Airflow
  * PostgreSQL table master_late_warnings
Airflow's own sla= setting only looks at scheduled runs, so it would never warn for a
run you start by hand. Other limits, without changing this file: Airflow Variable
master_limits, for example {"sales": 45, "view_360": 15}.

The report task adds one row per part to master_run_log (PostgreSQL): status,
minutes, limit, late or not. If a part failed, the report fails too, so the whole run
turns red.

Safety (project rule: never wipe data): this file only creates its two log tables
(IF NOT EXISTS) and adds rows to them. It does not call the API's
reset-and-automate. Before dag_02 may run, staging must hold at least as many sales
and demand rows as the warehouse, otherwise the run stops and nothing is touched.

No schedule: start it by hand. Close Power BI and Excel first.
"""

import json
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.models import DagModel, DagRun, Variable
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils import timezone
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.task_group import TaskGroup

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

DAG_ID = "dag_11_master_pipeline"
D = {"01": "dag_01_batch_ingestion", "02": "dag_02_transform_sdi", "03": "dag_03_query_layer",
     "04": "dag_04_inv_ingestion", "05": "dag_05_inv_transform", "06": "dag_06_inv_rekey_kpis",
     "08": "dag_08_cc_transform", "09": "dag_09_cc_kpis", "10": "dag_10_inventory_360"}
BUSY_CHECK = ["dag_00_data_generator", *D.values()]      # not dag_07: it only writes to PostgreSQL
DAG_OF = {**D, "rekey": D["06"]}                         # dag_06 can run twice: once before dag_04, once after dag_05
ACTIVE = (DagRunState.QUEUED, DagRunState.RUNNING)

LIMITS = {"sales": 30, "inventory": 30, "cold_chain": 20, "view_360": 10}      # minutes before a part is late
GIVE_UP = timedelta(hours=3)        # a sensor that waits longer than this fails
POLL_SEC = 15
RESUMES = 2                         # how often the master resumes a failed DAG

# data file, staging table and ID column that show whether a sales wave is loaded
SALES_IDS = [("05_pharmacy_sales_data", "pharmacy_sales", "SalesTransactionID"),
             ("06_hospital_demand_data", "hospital_demand", "HospitalDemandRecordID")]
FACT_OF = {"pharmacy_sales": "FactPharmacySales", "hospital_demand": "FactHospitalDemand"}

LOG_DDL = [
    """CREATE TABLE IF NOT EXISTS public.master_run_log (
        "RunID" TEXT NOT NULL, "Part" TEXT NOT NULL, "Status" TEXT NOT NULL, "StartedAt" TIMESTAMPTZ,
        "FinishedAt" TIMESTAMPTZ, "Minutes" NUMERIC(10,1), "LimitMinutes" NUMERIC(10,1), "IsLate" BOOLEAN,
        "LoggedAt" TIMESTAMPTZ NOT NULL DEFAULT now())""",
    """CREATE TABLE IF NOT EXISTS public.master_late_warnings (
        "RunID" TEXT NOT NULL, "Part" TEXT NOT NULL, "LimitMinutes" NUMERIC(10,1), "StartedAt" TIMESTAMPTZ,
        "WarnedAt" TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY ("RunID", "Part"))""",
]


# ══════════════════════════════════════════════
# Helpers
# ══════════════════════════════════════════════
def staging_engine():
    from dag_08_cc_transform import STAGING_CONN
    from sqlalchemy import create_engine
    return create_engine(STAGING_CONN)


def find_run(dag_id, run_id):
    runs = DagRun.find(dag_id=dag_id, run_id=run_id) if run_id else []
    return runs[0] if runs else None


def master_run_id(context, key):
    """Run ID of every DAG started by this master run. Fixed, so a retry finds the
    run it already started and never starts a second one."""
    return f"master__{context['run_id']}" + ("__rekey" if key == "rekey" else "")


def started_by(parent, trigger_task):
    """The run that `parent` started with its own TriggerDagRunOperator."""
    if parent is None or parent.state != DagRunState.SUCCESS:
        return None
    return parent.get_task_instance(trigger_task).xcom_pull(task_ids=trigger_task, key="trigger_run_id")


def child_run(context, key):
    """The run of dag_<key> that belongs to this master run, or None. dag_01 starts
    dag_02 and dag_02 starts dag_03 by themselves, so those are looked up."""
    own = find_run(DAG_OF[key], master_run_id(context, key))
    if own is None and key == "02":
        own = find_run(D["02"], started_by(child_run(context, "01"), "trigger_dag_02_transform"))
    if own is None and key == "03":
        own = find_run(D["03"], started_by(child_run(context, "02"), "trigger_dag_03_query"))
    return own


def start(context, key, conf=None):
    run = child_run(context, key)
    if run:
        print(f"{DAG_OF[key]} was already started by this master run ({run.run_id}, {run.state}): used as it is.")
        return
    from airflow.api.common.trigger_dag import trigger_dag
    trigger_dag(dag_id=DAG_OF[key], run_id=master_run_id(context, key), conf=conf or {}, replace_microseconds=False)
    print(f"Started {DAG_OF[key]} with {conf or 'no config'}")


def busy_runs():
    return [r for d in BUSY_CHECK for st in ACTIVE for r in DagRun.find(dag_id=d, state=st)]


def newest_state(dag_id):
    runs = [r for r in DagRun.find(dag_id=dag_id) if r.start_date]
    return max(runs, key=lambda r: r.start_date).state if runs else None


# ══════════════════════════════════════════════
# Late warnings
# ══════════════════════════════════════════════
def limit_minutes(part):
    own = Variable.get("master_limits", default_var=None)
    if own:
        try:
            return float(json.loads(own).get(part, LIMITS[part]))
        except (ValueError, TypeError, AttributeError) as e:
            print(f"Airflow Variable master_limits is not usable ({e}). Example: {{\"sales\": 45}}. Default used.")
    return LIMITS[part]


def part_tasks(context, part):
    return [t for t in context["dag_run"].get_task_instances() if t.task_id.startswith(part + ".")]


def part_begin(context, part):
    """The moment the part before it ended. (A sensor's own start_date moves with every check.)"""
    before = list(LIMITS)[:list(LIMITS).index(part)]
    ends = [t.end_date for t in context["dag_run"].get_task_instances()
            if t.end_date and (t.task_id == "check_ready" or t.task_id.split(".")[0] in before)]
    return max(ends)


def add_note(context, line, only_after=""):
    """Adds a line to the note of the DAG run (Grid view). Keeps what is there."""
    try:
        with create_session() as session:
            run = session.query(DagRun).filter_by(dag_id=DAG_ID, run_id=context["run_id"]).one()
            if line not in (run.note or "") and only_after in (run.note or ""):
                run.note = f"{run.note}\n\n{line}" if run.note else line
    except Exception as e:                              # a note is never worth a failed run
        print(f"could not write the note: {e}")


def warn_if_late(context, part):
    """Warns once per run and part when the part is over its limit. Returns True if late."""
    from sqlalchemy import text
    tis = part_tasks(context, part)
    if all(t.state in (None, "upstream_failed") for t in tis):
        return False                                    # never started
    begin, limit = part_begin(context, part), limit_minutes(part)
    done = all(t.state in ("success", "skipped", "failed", "upstream_failed") for t in tis)
    end = max(t.end_date for t in tis if t.end_date) if done else timezone.utcnow()
    if (end - begin).total_seconds() / 60 <= limit:
        return False
    with staging_engine().begin() as con:
        for ddl in LOG_DDL:
            con.execute(text(ddl))
        new = con.execute(text('INSERT INTO public.master_late_warnings ("RunID", "Part", "LimitMinutes", "StartedAt") '
                               'VALUES (:r, :p, :l, :s) ON CONFLICT DO NOTHING'),
                          {"r": context["run_id"], "p": part, "l": limit, "s": begin}).rowcount
    if new:
        line = f"LATE: {part} took longer than its limit of {limit:g} minutes."
        print(f"WARNING: {line} The run goes on.")
        add_note(context, line)
        try:
            from airflow.models.slamiss import SlaMiss
            with create_session() as session:
                session.merge(SlaMiss(task_id=part, dag_id=DAG_ID, execution_date=context["dag_run"].execution_date,
                                      timestamp=timezone.utcnow(), description=line, email_sent=False,
                                      notification_sent=True))
        except Exception as e:
            print(f"could not add it to Browse > SLA Misses: {e}")
    return True


# ══════════════════════════════════════════════
# Sensors and the resume
# ══════════════════════════════════════════════
def ready(part, needs, **context):
    """True when no other pipeline run is busy. Fails if a DAG this part builds on
    did not end well."""
    warn_if_late(context, part)
    busy = busy_runs()
    if busy:
        print("Waiting for: " + ", ".join(f"{r.dag_id} ({r.run_id}, {r.state})" for r in busy))
        return False
    bad = {D[k]: newest_state(D[k]) for k in needs if newest_state(D[k]) != DagRunState.SUCCESS}
    if bad:
        raise AirflowException(f"{part} needs these DAGs to have succeeded first: {bad}")
    print("Nothing else is running" + (f", and {', '.join(D[k] for k in needs)} succeeded." if needs else "."))
    return True


def dag_done(part, key, **context):
    """True when the run succeeded. Fails when it failed. Skips when this run has no such step."""
    warn_if_late(context, part)
    run = child_run(context, key)
    if run is None:
        raise AirflowSkipException(f"{DAG_OF[key]} is not needed in this run.")
    if run.state == DagRunState.SUCCESS:
        print(f"{DAG_OF[key]} succeeded ({run.run_id}).")
        return True
    if run.state == DagRunState.FAILED:
        failed = [t.task_id for t in run.get_task_instances(state=[TaskInstanceState.FAILED])]
        raise AirflowException(f"{DAG_OF[key]} failed in {', '.join(failed) or 'no single task'} (run {run.run_id}). "
                               "Its own task log shows why.")
    print(f"{DAG_OF[key]}: {run.state} ({run.run_id})")
    return False


def resume(context):
    """Runs before every retry of a wait task: clears only the failed tasks of the
    DAG, so that it goes on from there. The next try then waits for it."""
    key = context["ti"].task_id.rsplit("_", 1)[1]
    run = child_run(context, key)
    if run is None or run.state != DagRunState.FAILED:
        return
    from airflow.models.dagbag import DagBag
    bag = DagBag(read_dags_from_db=True)
    n = bag.get_dag(run.dag_id).clear(start_date=run.execution_date, end_date=run.execution_date,
                                      only_failed=True, dag_bag=bag)
    print(f"Resumed {run.dag_id} from where it failed ({n} tasks cleared).")


# ══════════════════════════════════════════════
# Tasks
# ══════════════════════════════════════════════
def check_ready():
    """A DAG that is switched off would stay queued forever, so look first."""
    with create_session() as session:
        known = {m.dag_id: m.is_paused for m in session.query(DagModel).filter(
            DagModel.dag_id.in_(list(D.values())), DagModel.is_active)}
    missing = [d for d in D.values() if d not in known]
    off = [d for d in D.values() if known.get(d)]
    if missing:
        raise AirflowException(f"These DAGs are missing or have an import error: {missing}")
    if off:
        raise AirflowException(f"Switch these DAGs on in the Airflow UI first: {off}")
    print("All 9 DAGs are there and switched on.")


def sales_wave_state(wave, con):
    """'loaded' or 'new'. A wave that is only partly in staging raises an error."""
    import pandas as pd
    from dag_08_cc_transform import DATA_DIR
    from sqlalchemy import text

    found = {}
    for stem, table, col in SALES_IDS:
        path = next((p for ext in (".xlsx", ".csv")          # same order as dag_01
                     if os.path.exists(p := os.path.join(DATA_DIR, wave, stem + ext))), None)
        if path is None:
            return "no files"
        head = (pd.read_excel if path.endswith("x") else pd.read_csv)(path, usecols=[col], nrows=200)
        found[table] = bool(con.execute(text(f"SELECT to_regclass('public.{table}')")).scalar()) and bool(con.execute(
            text(f'SELECT 1 FROM public.{table} WHERE "{col}" = ANY(:ids) LIMIT 1'),
            {"ids": head[col].dropna().astype(str).tolist()}).scalar())
    logged = []
    if con.execute(text("SELECT to_regclass('public.ingestion_metrics')")).scalar():
        logged = [r[0] for r in con.execute(text(
            'SELECT DISTINCT "TableName" FROM public.ingestion_metrics WHERE "BatchFolder" = :w '
            "AND \"TableName\" NOT LIKE 'inv%'"), {"w": wave})]
    if all(found.values()):
        return "loaded"
    if not any(found.values()) and not logged:
        return "new"
    raise AirflowException(
        f"{wave} is only partly in sales staging (rows found: {found}, logged as loaded: {logged}). "
        "Running dag_01 again would add the loaded files a second time, so nothing was started.")


def start_sales(**context):
    from dag_04_inv_daily import WAVES
    from dag_08_cc_transform import DUCKDB_PATH, duck
    from sqlalchemy import text

    for key in ("01", "02"):
        if child_run(context, key):
            return start(context, key)                       # a retry: already started

    with staging_engine().connect() as con:
        states = {w: sales_wave_state(w, con) for w in WAVES}
        rows = {t: con.execute(text(f"SELECT COUNT(*) FROM public.{t}")).scalar() for t in FACT_OF
                if con.execute(text(f"SELECT to_regclass('public.{t}')")).scalar()}
    print(f"Sales waves: {states}")

    facts = dict.fromkeys(FACT_OF, 0)
    if os.path.exists(DUCKDB_PATH):
        db = duck(read_only=True)
        have = {r[0] for r in db.execute("SELECT table_name FROM information_schema.tables").fetchall()}
        facts = {t: db.execute(f"SELECT COUNT(*) FROM {f}").fetchone()[0] if f in have else 0 for t, f in FACT_OF.items()}
        db.close()
    print(f"Rows in staging: {rows}\nRows in the warehouse: {facts}")
    lost = {t: f"staging {rows.get(t, 0):,}, warehouse {n:,}" for t, n in facts.items() if rows.get(t, 0) < n}
    if lost:
        raise AirflowException(f"Staging has fewer rows than the warehouse ({lost}). dag_02 rebuilds the sales "
                               "tables from staging, so those rows would be lost. Nothing was started.")

    new = [w for w in WAVES if states[w] == "new"]
    if new:
        print(f"New sales wave: {new[0]}" + (f". Run the master again for {new[1:]}." if new[1:] else ""))
        return start(context, "01", {"batch_folder": new[0]})
    if not rows:
        raise AirflowException("There is no sales data in staging and no wave to load.")
    why = ("rebuild_sales was ticked" if context["params"].get("rebuild_sales")
           else "the warehouse is behind staging" if facts != rows
           else "the last run did not finish" if any(newest_state(D[k]) == DagRunState.FAILED for k in ("02", "03"))
           else None)
    if why is None:
        raise AirflowSkipException("Sales is up to date: no new wave, and the warehouse has every staging row.")
    print(f"Rebuilding the sales tables from staging: {why}.")
    # no batch_folder on purpose: then dag_03 does not start the inventory chain, the master does
    start(context, "02")


def last_success(dag_id):
    return max((r.start_date for r in DagRun.find(dag_id=dag_id, state=DagRunState.SUCCESS) if r.start_date), default=None)


def start_rekey(**context):
    """dag_02 numbers the medicines and dates again. After a new price that shifts the keys, and
    dag_05 then stops on the old inventory rows. dag_06 puts them right, so it has to go first."""
    sales, rekeyed = last_success(D["02"]), last_success(D["06"])
    if child_run(context, "rekey") is None and (not rekeyed or not sales or rekeyed > sales):
        raise AirflowSkipException("The inventory keys are up to date: dag_02 has not run since the last dag_06.")
    start(context, "rekey")


def start_inventory(**context):
    """The oldest wave that is not loaded, else the newest (as dag_04_inv_daily does).
    Only waves that sales already has, so that inventory never runs ahead of it."""
    from dag_04_inv_daily import available_waves, loaded_waves
    with staging_engine().connect() as con:
        waves = [w for w in available_waves() if sales_wave_state(w, con) in ("loaded", "no files")]
    loaded = loaded_waves()
    if not waves:
        raise AirflowException("no wave folder in data/ that sales has loaded")
    pending = [w for w in waves if w not in loaded]
    wave = pending[0] if pending else waves[-1]
    print(f"Inventory waves in staging: {sorted(loaded)}. " + (f"New: {pending}, loading {wave}." if pending
          else f"Nothing new, refreshing {wave} (0 new rows)."))
    start(context, "04", {"batch_folder": wave})


def start_dag_05(**context):
    start(context, "05", {"batch_folder": child_run(context, "04").conf["batch_folder"]})


def start_dag_06(**context):
    start(context, "06", {"batch_folder": child_run(context, "04").conf["batch_folder"]})


def start_cold_chain(**context):
    from sqlalchemy import text
    with staging_engine().connect() as con:
        if con.execute(text("SELECT to_regclass('public.cc_stream_metrics')")).scalar():
            for w, pct in con.execute(text('SELECT "Wave", ROUND(100.0 * MAX("ToRow") / MAX("FileRows")) '
                                           'FROM public.cc_stream_metrics GROUP BY 1 ORDER BY MIN("LoadedAt")')):
                print(f"Sensor data of {w}: {pct}% streamed")
    print("Taking what is there. The rest follows in a later run.")
    start(context, "08")


def start_dag_09(**context):
    start(context, "09")


def start_dag_10(**context):
    start(context, "10")


def report(**context):
    from sqlalchemy import text
    rows = []
    for part in LIMITS:
        tis = part_tasks(context, part)
        states = {t.state for t in tis}
        ran = [t for t in tis if t.start_date and t.state != "upstream_failed"]
        status = ("failed" if "failed" in states else "not run" if not ran or "upstream_failed" in states
                  else "nothing new" if any(t.task_id == f"{part}.start" and t.state == "skipped" for t in tis) else "ok")
        begin = part_begin(context, part) if ran else None
        end = max((t.end_date for t in ran if t.end_date), default=None)
        rows.append({"r": context["run_id"], "p": part, "s": status, "b": begin, "e": end,
                     "m": round((end - begin).total_seconds() / 60, 1) if begin and end else None,
                     "l": limit_minutes(part), "late": warn_if_late(context, part)})
    with staging_engine().begin() as con:
        for ddl in LOG_DDL:
            con.execute(text(ddl))
        con.execute(text('INSERT INTO public.master_run_log ("RunID", "Part", "Status", "StartedAt", "FinishedAt", '
                         '"Minutes", "LimitMinutes", "IsLate") VALUES (:r, :p, :s, :b, :e, :m, :l, :late)'), rows)
    print(f"{'part':12s} {'status':12s} {'minutes':>8s} {'limit':>6s}")
    for x in rows:
        print(f"{x['p']:12s} {x['s']:12s} {x['m'] if x['m'] is not None else '-':>8} {x['l']:>6g}" + ("  LATE" if x["late"] else ""))
    broken = [x["p"] for x in rows if x["s"] in ("failed", "not run")]
    if broken or context["dag_run"].get_task_instance("check_ready").state != "success":
        line = f"FAILED: {', '.join(x['p'] for x in rows if x['s'] == 'failed') or 'check_ready'}. See the red task."
        add_note(context, line)
        raise AirflowException(line)
    add_note(context, "FIXED: all parts have finished now.", only_after="FAILED:")


# ──────────────────────────────────────────────
# DAG
# ──────────────────────────────────────────────
dag = DAG(
    dag_id=DAG_ID,
    default_args={"owner": "clarity_pharma", "retries": 1, "retry_delay": timedelta(minutes=1)},
    description="Runs sales, inventory, cold chain and 360 in order, with retries and late warnings",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"rebuild_sales": Param(False, type="boolean", title="Rebuild sales",
                                   description="Rebuild the sales tables from staging even if there is no new sales data.")},
    tags=["master", "orchestration", "sla"],
)


def ready_sensor(task_id, part, needs):
    # none_failed: also go on when the part before was skipped because there was nothing new
    return PythonSensor(task_id=task_id, python_callable=ready, op_kwargs={"part": part, "needs": needs},
                        mode="reschedule", poke_interval=POLL_SEC, timeout=GIVE_UP.total_seconds(),
                        trigger_rule="none_failed", dag=dag)


def wait_dag(part, key, resumes=RESUMES):
    return PythonSensor(task_id="wait_rekey" if key == "rekey" else f"wait_dag_{key}", python_callable=dag_done, op_kwargs={"part": part, "key": key},
                        mode="reschedule", poke_interval=POLL_SEC, timeout=GIVE_UP.total_seconds(),
                        retries=resumes, on_retry_callback=resume, trigger_rule="none_failed", dag=dag)


def py(task_id, fn, **kwargs):
    return PythonOperator(task_id=task_id, python_callable=fn, dag=dag, **kwargs)


t_ready = py("check_ready", check_ready, retries=0)

with TaskGroup("sales", dag=dag) as g_sales:
    # dag_01 appends rows, so it is never resumed from here
    ready_sensor("wait_until_free", "sales", []) >> py("start", start_sales) >> wait_dag("sales", "01", resumes=0) \
        >> wait_dag("sales", "02") >> wait_dag("sales", "03")

with TaskGroup("inventory", dag=dag) as g_inventory:
    ready_sensor("wait_for_sales", "inventory", ["02", "03"]) >> py("start_rekey", start_rekey) >> wait_dag("inventory", "rekey") \
        >> py("start", start_inventory, trigger_rule="none_failed") >> wait_dag("inventory", "04") \
        >> py("start_dag_05", start_dag_05) >> wait_dag("inventory", "05") \
        >> py("start_dag_06", start_dag_06) >> wait_dag("inventory", "06")

with TaskGroup("cold_chain", dag=dag) as g_cold_chain:
    ready_sensor("wait_for_inventory", "cold_chain", ["06"]) >> py("start", start_cold_chain) >> wait_dag("cold_chain", "08") \
        >> py("start_dag_09", start_dag_09) >> wait_dag("cold_chain", "09")

with TaskGroup("view_360", dag=dag) as g_360:
    ready_sensor("wait_for_all_marts", "view_360", ["03", "06", "09"]) >> py("start", start_dag_10) >> wait_dag("view_360", "10")

t_report = py("report", report, trigger_rule="all_done", retries=0)

t_ready >> g_sales >> g_inventory >> g_cold_chain >> g_360 >> t_report
