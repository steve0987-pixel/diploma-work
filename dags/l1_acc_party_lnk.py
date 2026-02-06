"""
DAG: l1_acc_party_lnk
Creates link table between accounts and parties
- account_key: MD5 hash of account_id
- party_key: MD5 hash of party_id
This is needed for Task 10 to join account_sat with party_client_sat
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'l1_acc_party_lnk',
    default_args=default_args,
    description='Create link table l1.acc_party_lnk from l0.stg_acc',
    schedule_interval=None,
    catchup=False,
)

def create_schema_and_table():
    """Create l1 schema and acc_party_lnk table if not exists"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    create_schema_sql = "CREATE SCHEMA IF NOT EXISTS l1;"
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS l1.acc_party_lnk (
        account_key TEXT,
        party_key TEXT,
        load_dt TIMESTAMP WITH TIME ZONE
    );
    """
    
    hook.run(create_schema_sql)
    hook.run(create_table_sql)

def transform_and_load():
    """Create link records from l0.stg_acc"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    # Truncate table before loading
    hook.run("TRUNCATE TABLE l1.acc_party_lnk;")
    
    # Create links from account to party
    transform_sql = """
    INSERT INTO l1.acc_party_lnk (account_key, party_key, load_dt)
    SELECT DISTINCT
        MD5(account_id) as account_key,
        MD5(party_id) as party_key,
        NOW() as load_dt
    FROM l0.stg_acc
    WHERE account_id IS NOT NULL AND account_id != ''
      AND party_id IS NOT NULL AND party_id != '';
    """
    
    hook.run(transform_sql)

create_schema_task = PythonOperator(
    task_id='create_schema_and_table',
    python_callable=create_schema_and_table,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform_and_load',
    python_callable=transform_and_load,
    dag=dag,
)

create_schema_task >> transform_task
