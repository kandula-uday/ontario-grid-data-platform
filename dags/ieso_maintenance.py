from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

from common import alert_on_failure

with DAG(
    dag_id="ieso_maintenance",
    schedule="0 6 * * 0",                 # Sundays 06:00 UTC, far from the 19:00 pipeline
    start_date=datetime(2026, 11, 29),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10),
                  "on_failure_callback": alert_on_failure},
    tags=["volta", "maintenance"],
) as dag:
    BashOperator(
        task_id="optimize_vacuum",
        bash_command="spark-submit --driver-memory 1g /opt/airflow/jobs/maintenance.py "
                     "--run-ts {{ logical_date.isoformat() }}",
        execution_timeout=timedelta(minutes=30),
    )