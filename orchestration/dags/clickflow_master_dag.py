"""ETL12-B candidate, manual and paused. Do not deploy while other writers run."""
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import subprocess

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

ROOT = Path(os.environ.get("CF_PROJECT_ROOT", "/home/clickflow/ClickFlow_Starter_Kit"))
POOL = "clickflow_writer"


def _invoke(step, day, route=None, fast_ana12=False):
    env = os.environ.copy()
    env["CLICKFLOW_ANA12_FAST_V2"] = "1" if step == "business" and fast_ana12 else "0"
    if route is not None:
        env["CLICKFLOW_ETL12B_CONTEXT"] = json.dumps(route, sort_keys=True)
    # Existing runtime environment contains Hadoop, Spark, Python and master settings.
    # Fixed shell code; step/day are passed as shell positional arguments, not interpolated.
    command = ["bash", "-c",
               'set -eo pipefail; source runtime/phase3.env; '
               'export CLICKFLOW_DRIVER_HOST="$(tailscale ip -4 | head -n 1)"; '
               'test -n "$CLICKFLOW_DRIVER_HOST"; '
               'exec "$CF_SPARK_PYTHON" -m orchestration.etl12b_runner "$@"',
               "etl12b", step, "--day", day]
    if step != "business":
        return subprocess.run(command, cwd=ROOT, env=env, text=True, check=True,
                              stdout=subprocess.PIPE if step == "discover" else None)
    # Stream child logs through Airflow (do not read the inherited driver pipe).
    log = logging.getLogger(__name__)
    with subprocess.Popen(command, cwd=ROOT, env=env, text=True, errors="replace",
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          bufsize=1) as process:
        for line in process.stdout:
            log.info("%s", line.rstrip())
        rc = process.wait()
        if rc:
            raise subprocess.CalledProcessError(rc, command)


def discover(**ctx):
    params = ctx["params"]
    if not params["exclusive_window"] or params["day"] == "HOLD":
        print("ETL12B_HOLD: no exclusive window/day approved")
        return False
    result = _invoke("discover", params["day"])
    print(result.stdout, end="")
    matches = [line for line in result.stdout.splitlines() if line.startswith("ETL12B_DISCOVER ")]
    if len(matches) != 1:
        raise RuntimeError("Missing/ambiguous discovery marker")
    route = json.loads(matches[0].split(" ", 1)[1])
    if route is None:
        return False
    ctx["ti"].xcom_push(key="route", value=route)
    return True


def run_step(step, **ctx):
    route = ctx["ti"].xcom_pull(task_ids="discover_approved_day", key="route")
    if not route or not ctx["params"]["exclusive_window"]:
        raise RuntimeError("Missing approved route or exclusive window")
    if step == "business" and ctx["params"].get("fast_ana12", False):
        _invoke(step, ctx["params"]["day"], route, fast_ana12=True)
    else:
        _invoke(step, ctx["params"]["day"], route)


def choose_route(**ctx):
    route = ctx["ti"].xcom_pull(task_ids="discover_approved_day", key="route")
    if not route or route["day"] != ctx["params"]["day"]:
        raise RuntimeError("Missing matching route")
    return "kafka_producer" if route["day"] == "REPLAY" else "bronze_to_silver"


def ml_enabled(**ctx):
    if not ctx["params"]["run_ml"]:
        print("ETL12B_ML_NOT_REQUESTED: business only, not full end-to-end PASS")
        return False
    return True


with DAG(
    dag_id="clickflow_master_dag",
    start_date=datetime(2026, 12, 25, tzinfo=timezone.utc),
    schedule=None, catchup=False, max_active_runs=1, max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0},
    params={
        "day": Param("HOLD", enum=["HOLD", "2020-02-26", "2020-02-27", "REPLAY"]),
        "exclusive_window": Param(False, type="boolean"),
        "run_ml": Param(False, type="boolean"),
        "fast_ana12": Param(False, type="boolean"),
    },
    tags=["clickflow", "etl12b", "integration"],
) as dag:
    start = ShortCircuitOperator(task_id="discover_approved_day", python_callable=discover, pool=POOL)
    ingest = PythonOperator(task_id="bronze_to_silver", python_callable=run_step,
                            op_kwargs={"step": "ingest"}, pool=POOL, do_xcom_push=False)
    branch = BranchPythonOperator(task_id="choose_ingestion", python_callable=choose_route, pool=POOL)
    producer = PythonOperator(task_id="kafka_producer", python_callable=run_step,
                              op_kwargs={"step": "produce"}, pool=POOL, do_xcom_push=False)
    consumer = PythonOperator(task_id="kafka_to_bronze", python_callable=run_step,
                              op_kwargs={"step": "consume"}, pool=POOL, do_xcom_push=False)
    replay_silver = PythonOperator(task_id="replay_bronze_to_silver", python_callable=run_step,
                                   op_kwargs={"step": "replay_silver"}, pool=POOL, do_xcom_push=False)
    business = PythonOperator(task_id="session_gold_validate_publish", python_callable=run_step,
                              op_kwargs={"step": "business"}, pool=POOL, do_xcom_push=False,
                              trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    ml_gate = ShortCircuitOperator(task_id="ml_authorized", python_callable=ml_enabled, pool=POOL)
    ml = PythonOperator(task_id="features_and_active_model_prediction", python_callable=run_step,
                        op_kwargs={"step": "ml"}, pool=POOL, do_xcom_push=False)
    start >> branch
    branch >> ingest >> business
    branch >> producer >> consumer >> replay_silver >> business
    business >> ml_gate >> ml
