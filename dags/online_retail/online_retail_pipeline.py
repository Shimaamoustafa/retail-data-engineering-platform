
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="online_retail_pipeline",
    description="Run retail transformation and data quality pipeline",
    start_date=datetime(2026, 12, 1),
    schedule_interval=None,
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    dagrun_timeout=timedelta(minutes=45),
    tags=["retail", "data-quality"],
) as dag:

    run_retail_pipeline = BashOperator(
        task_id="run_retail_pipeline",
        bash_command=(
            "python "
            "/opt/airflow/online_retail_data/src/processing/retail_pipline.py"
        ),
           execution_timeout=timedelta(minutes=3),
    )
