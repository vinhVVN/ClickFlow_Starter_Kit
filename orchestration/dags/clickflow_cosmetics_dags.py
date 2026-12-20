"""Airflow 2.10.5 -- one historical DAG and scheduled incremental replay of CSV history."""
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

# The variable points to TV2's locally deployed phase3_worker.sh.
# The task command is generated from fixed arguments, not external CSV data.
RUNNER="{{ var.value.clickflow_phase3_runner }}"
COMMON=dict(start_date=datetime(2026,12,20,tzinfo=timezone.utc),catchup=False,
            max_active_runs=1,is_paused_upon_creation=True,
            default_args={"retries":2,"retry_delay":timedelta(minutes=3)},
            tags=["clickflow","cosmetics","silver"])

def task(task_id, command):
    return BashOperator(task_id=task_id,bash_command='bash "'+RUNNER+'" '+command,
                        pool="clickflow_writer",do_xcom_push=False)

with DAG("clickflow_cosmetics_historical",schedule=None,**COMMON) as historical:
    previous=task("validate_sources_and_legacy","preflight")
    for month,file,rid in [
        ("october","2019-Oct.csv","oct_history"),("november","2019-Nov.csv","nov_history"),
        ("december","2019-Dec.csv","dec_history"),("january","2020-Jan.csv","jan_history"),
        ("february","2020-Feb.csv","feb_history")]:
        with TaskGroup(group_id=month) as group:
            stage=task("stage_month","stage "+file)
            transform=task("bronze_to_silver","run "+rid)
            stage >> transform
        previous >> group
        previous=group
    previous >> task("reconcile_and_handoff","audit historical")

with DAG("clickflow_cosmetics_incremental",schedule="*/15 * * * *",**COMMON) as incremental:
    task("process_next_approved_day","incremental")
