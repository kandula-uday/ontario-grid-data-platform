import os
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator



RUN_TS = "{{ logical_date.strftime('%Y-%m-%dT%H:00') }}"   # Airflow's logical time -> our --run-ts

def spark(job):
    return f"spark-submit --driver-memory 1g /opt/airflow/jobs/{job} --run-ts {RUN_TS}"

def alert_on_failure(context):
    ti = context["task_instance"]
    print(f"🚨 ALERT: {ti.dag_id}.{ti.task_id} FAILED "
          f"run={context['dag_run'].run_id} try={ti.try_number}")

with DAG(
    dag_id="ieso_lakehouse",
    schedule="0 19 * * *",          # 19:00 UTC = 2 PM EST, after demand (~07:30) and DA prices (~13:30) publish
    start_date=datetime(2026, 11, 25),
    catchup=False,
    max_active_runs=1,               # Delta tables: no two runs writing at once
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=30),
                  "on_failure_callback": alert_on_failure},
    tags=["ieso", "lakehouse"],
) as dag:
    ingest = BashOperator(task_id="ingest_bronze",
        bash_command=f"python /opt/airflow/ingest/ieso_ingest.py --run-ts {RUN_TS}")
    silver_demand = BashOperator(task_id="silver_demand", bash_command=spark("silver_demand.py"))
    silver_price  = BashOperator(task_id="silver_price",  bash_command=spark("silver_price.py"))
    STAGE = f"s3a://{os.getenv('GOLD_BUCKET', 'gold')}/_staging/ieso"
    gold_stage = BashOperator(task_id="gold_stage",
        bash_command=spark("gold_demand_price.py") + f" --target-root {STAGE}")
    #gold          = BashOperator(task_id="gold",          bash_command=spark("gold_demand_price.py"))
    quality = BashOperator(task_id="quality_check",
        bash_command=spark("quality_check.py") + f" --gold-root {STAGE}",
        retries=1, retry_delay=timedelta(minutes=1))
    publish = BashOperator(task_id="publish_gold", bash_command=spark("publish_gold.py"))

    ingest >> [silver_demand, silver_price] >> gold_stage >> quality >> publish