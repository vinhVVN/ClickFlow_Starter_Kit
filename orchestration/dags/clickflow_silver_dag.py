"""Airflow 2.10.5: scheduled source preparation and Silver range execution.
This is TV2 ingestion, not cross-owner business/ML publication.
"""
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator

# Set CF_PREPARE_RUNNER and CF_RANGE_RUNNER in the Airflow service environment.
# Both must execute on the same configured submit host (local or SSH).
with DAG("clickflow_silver_ingestion",
         start_date=datetime(2026,12,20,tzinfo=timezone.utc),
         schedule="*/5 * * * *", catchup=False, max_active_runs=1,
         is_paused_upon_creation=True,
         default_args={"retries":2,"retry_delay":timedelta(minutes=2)},
         tags=["clickflow","silver"]) as dag:
    prepare_range=BashOperator(
        task_id="prepare_next_source_range",
        bash_command='test -n "${CF_PREPARE_RUNNER:-}" && bash -lc "$CF_PREPARE_RUNNER"',
        append_env=True,do_xcom_push=False,
    )
    run_range=BashOperator(
        task_id="bronze_to_silver",
        bash_command='test -n "${CF_RANGE_RUNNER:-}" && bash -lc "$CF_RANGE_RUNNER"',
        append_env=True,do_xcom_push=False,
    )
    prepare_range >> run_range
