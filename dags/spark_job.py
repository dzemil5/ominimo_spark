from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="spark_policy_validator",
    start_date=datetime(2026, 4, 26),
    schedule=None,
    catchup=False
) as dag:

    run_spark = BashOperator(
        task_id="run_spark_submit",
        bash_command="""
        spark-submit /app/src/main.py \
          --input /app/data/input \
          --output /app/data/output \
          --metadata /app/config/metadata.json \
          --env dev
        """
    )