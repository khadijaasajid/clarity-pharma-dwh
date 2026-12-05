"""
Phase 2 (INV) - step 6: daily snapshot extraction
=================================================
A small scheduled DAG (@daily, catchup=False) that starts dag_04 once a day,
so the warehouse snapshot extraction is automated even when no SDI wave runs.

    dag_04_inv_daily_extract (00:00 UTC) ──► dag_04 ──► dag_05 ──► dag_06   (dag_05/06 only when run_inv is on)

Which wave it loads:
  * the oldest wave whose files exist (data/<wave> or data/inv/<wave>) but are not
    yet in all three INV staging tables, so waves still load in order;
  * if every wave is loaded, the latest wave again: dag_04 then inserts 0 rows and
    dag_05 / dag_06 refresh the mart, views and exports (tested in step 5).

It skips the day (and says why in the log) when:
  * an SDI DAG (dag_00..dag_03) is running or queued: SDI goes first, and dag_00
    may still be writing the files;
  * a dag_04 / dag_05 / dag_06 run is already running or queued (e.g. the chain);
  * no wave folder exists yet.

dag_04 itself is unchanged: manual runs and the dag_03 chain work as before.
Pause this DAG in the Airflow UI to stop the daily runs.
Read-only on the data: it only reads folder names and SELECT DISTINCT from staging.
"""

import os
import re
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

sys.path.insert(0, "/opt/airflow/scripts")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from inv_chain import sdi_busy, switch_on, switch_value  # noqa: E402

DATA_DIR = "/opt/airflow/data"
WAVES = ["baseline", "batch_1", "batch_2"]          # same list as dag_04
INV_TABLES = ["inv_manufacturing", "inv_deliveries", "inv_warehouse_snapshot"]
INV_DAGS = ["dag_04_inv_ingestion", "dag_05_inv_transform", "dag_06_inv_rekey_kpis"]
STAGING_CONN = os.environ.get("STAGING_DB_CONN",
                              "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")


def loaded_waves():
    """Waves present in all three INV staging tables (empty set if a table is missing)."""
    from sqlalchemy import create_engine, text
    engine = create_engine(STAGING_CONN)
    sets = []
    with engine.connect() as con:
        for t in INV_TABLES:
            if not con.execute(text(f"SELECT to_regclass('public.{t}')")).scalar():
                return set()
            sets.append({r[0] for r in con.execute(text(f'SELECT DISTINCT "SourceBatch" FROM public.{t}'))})
    return set.intersection(*sets)


def available_waves():
    return [w for w in WAVES
            if os.path.isdir(os.path.join(DATA_DIR, w)) or os.path.isdir(os.path.join(DATA_DIR, "inv", w))]


def inv_busy():
    from airflow.models import DagRun
    from airflow.utils.state import DagRunState
    return [f"{d} ({r.run_id})" for d in INV_DAGS for st in (DagRunState.RUNNING, DagRunState.QUEUED)
            for r in DagRun.find(dag_id=d, state=st)]


def pick_wave(**context):
    """Returns True (go on) and pushes the wave, or False (skip today) with the reason in the log."""
    busy = sdi_busy()
    if busy:
        print(f"Skip today: SDI is running ({', '.join(busy)}). SDI goes first; the chain from dag_03 "
              "will load inventory for that wave anyway.")
        return False
    busy = inv_busy()
    if busy:
        print(f"Skip today: inventory DAGs already running ({', '.join(busy)}).")
        return False
    avail = available_waves()
    if not avail:
        print(f"Skip today: no wave folder in {DATA_DIR} yet.")
        return False
    loaded = loaded_waves()
    pending = [w for w in avail if w not in loaded]
    wave = pending[0] if pending else avail[-1]
    print(f"Waves with files: {avail} | in staging: {sorted(loaded, key=WAVES.index)} | "
          f"{'loading ' + wave if pending else 'all loaded, refreshing ' + wave + ' (0 new rows expected)'}")
    context["ti"].xcom_push(key="wave", value=wave)
    return True


def trigger_dag_04(**context):
    from airflow.api.common.trigger_dag import trigger_dag
    wave = context["ti"].xcom_pull(task_ids="pick_wave", key="wave")
    if not re.fullmatch(r"baseline|batch_\d+", str(wave)):
        raise ValueError(f"unexpected wave {wave!r}")
    chain = switch_on()          # dag_05 / dag_06 follow only when the run_inv switch is on
    run_id = f"inv_daily__{wave}__{datetime.now():%Y%m%dT%H%M%S%f}"
    trigger_dag(dag_id="dag_04_inv_ingestion", run_id=run_id,
                conf={"batch_folder": wave, "chain": chain}, replace_microseconds=False)
    print(f"Triggered dag_04 for {wave} (run_id {run_id}); run_inv = {switch_value()!r}, "
          f"{'dag_05 and dag_06 will follow' if chain else 'dag_04 only'}")
    return run_id


dag = DAG(
    dag_id="dag_04_inv_daily_extract",
    default_args={"owner": "clarity_pharma", "retries": 1, "retry_delay": timedelta(minutes=2)},
    description="INV step 6: daily snapshot extraction (starts dag_04 for the next / latest wave)",
    schedule_interval="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,                   # no back-fill of missed days
    max_active_runs=1,
    tags=["inv", "schedule", "daily"],
)

t_pick = ShortCircuitOperator(task_id="pick_wave", python_callable=pick_wave, dag=dag)
t_trigger = PythonOperator(task_id="trigger_dag_04", python_callable=trigger_dag_04, dag=dag)

# pick_wave (skip the day if SDI / inventory is busy) → trigger_dag_04
t_pick >> t_trigger
