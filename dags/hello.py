from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

with DAG(
    dag_id="test_hello",
    start_date=days_ago(1),
    schedule=None,
    catchup=False,
) as dag:
    EmptyOperator(task_id="ok")
