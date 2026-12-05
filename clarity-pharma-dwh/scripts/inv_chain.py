"""
Phase 2 (INV) - step 5: chain helpers shared by dag_04, dag_05 and dag_06
=========================================================================
Chain (only when the Airflow Variable run_inv is on):

    dag_03 (SDI, last task) -> dag_04 -> dag_05 -> dag_06

* Switch: Airflow Variable "run_inv" = true / false. Missing counts as false.
  Turn on:  airflow variables set run_inv true
  Turn off: airflow variables set run_inv false
* A run only hands on to the next DAG when it was itself started by the chain
  (conf "chain": true). A manual trigger runs that one DAG and stops, as before.
* SDI always goes first: before dag_05 / dag_06 open DuckDB for writing they
  wait until no SDI DAG (dag_00..dag_03) is running or queued, so an
  inventory run never holds the DuckDB lock while SDI needs it.
"""

import re
import time
from datetime import datetime

SWITCH = "run_inv"
ON_VALUES = ("true", "1", "yes", "on")
WAVE_RE = r"baseline|batch_\d+"
SDI_DAGS = ["dag_00_data_generator", "dag_01_batch_ingestion", "dag_02_transform_sdi", "dag_03_query_layer"]
WAIT_MAX_SEC = 2 * 60 * 60
WAIT_POLL_SEC = 15


def switch_value():
    from airflow.models import Variable
    return str(Variable.get(SWITCH, default_var="false")).strip().lower()


def switch_on():
    return switch_value() in ON_VALUES


def is_chained(context):
    conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}
    return conf.get("chain") in (True, "true", "True", 1, "1")


def trigger_next(context, next_dag_id, wave):
    """Last task of dag_04 / dag_05: start the next DAG of the chain if this run
    came from the chain and the switch is still on. Returns the new run_id or None."""
    if not is_chained(context):
        print(f"Manual run (no 'chain' in conf): {next_dag_id} is not triggered.")
        return None
    if not switch_on():
        print(f"{SWITCH} = {switch_value()!r}: chain stops here, {next_dag_id} is not triggered.")
        return None
    if not re.fullmatch(WAVE_RE, str(wave)):
        raise ValueError(f"unexpected wave {wave!r}")
    from airflow.api.common.trigger_dag import trigger_dag
    run_id = f"inv_chain__{wave}__{datetime.now():%Y%m%dT%H%M%S%f}"
    trigger_dag(dag_id=next_dag_id, run_id=run_id, conf={"batch_folder": wave, "chain": True},
                replace_microseconds=False)
    print(f"Triggered {next_dag_id} for {wave} (run_id {run_id})")
    return run_id


def sdi_busy():
    """SDI DAG runs that are running or queued right now."""
    from airflow.models import DagRun
    from airflow.utils.state import DagRunState
    busy = []
    for d in SDI_DAGS:
        for st in (DagRunState.RUNNING, DagRunState.QUEUED):
            busy += [f"{d} ({r.run_id})" for r in DagRun.find(dag_id=d, state=st)]
    return busy


def wait_for_sdi_idle(max_wait_sec=WAIT_MAX_SEC, poll_sec=WAIT_POLL_SEC):
    """Block until no SDI DAG is running or queued (SDI has priority on DuckDB)."""
    t0 = time.time()
    while True:
        busy = sdi_busy()
        if not busy:
            if time.time() - t0 > 1:
                print(f"SDI idle after {time.time() - t0:.0f}s, continuing.")
            return
        waited = time.time() - t0
        if waited > max_wait_sec:
            raise TimeoutError(f"SDI still busy after {waited:.0f}s: {busy}")
        print(f"SDI is running ({', '.join(busy)}); inventory waits {poll_sec}s "
              f"(waited {waited:.0f}s so far).")
        time.sleep(poll_sec)
