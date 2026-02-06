from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="live_test_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["test"],
) as dag:
    task = BashOperator(
        task_id="hello_live",
        bash_command="echo 'Live DAG mounting works!'",
    )
