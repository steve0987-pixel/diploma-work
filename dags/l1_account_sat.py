"""
DAG: l1_account_sat
Transforms data from l0.stg_acc into l1.account_sat
- account_key: MD5 hash of account_id as UUID
- acc_tp: account_type
- start_dt: open_date as DATE
- status: status
- balance: balance
- load_dt: current timestamp
Filters: account_id not null, deduplicate by most recent open_date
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
    'l1_account_sat',
    default_args=default_args,
    description='Transform l0.stg_acc into l1.account_sat',
    schedule_interval=None,
    catchup=False,
)

def create_schema_and_table():
    """Create l1 schema and account_sat table if not exists"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    create_schema_sql = "CREATE SCHEMA IF NOT EXISTS l1;"
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS l1.account_sat (
        account_key TEXT,
        acc_tp TEXT,
        start_dt DATE,
        status TEXT,
        balance BIGINT,
        load_dt TIMESTAMP WITH TIME ZONE
    );
    """
    
    hook.run(create_schema_sql)
    hook.run(create_table_sql)

def transform_and_load():
    """Transform and load data from l0.stg_acc to l1.account_sat"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    # Truncate table before loading
    hook.run("TRUNCATE TABLE l1.account_sat;")
    
    # Transform and insert
    # - MD5 hash of account_id as UUID format (32 hex chars)
    # - Filter: account_id is not null
    # - Deduplicate: keep only record with most recent open_date per account_id
    transform_sql = """
    INSERT INTO l1.account_sat (account_key, acc_tp, start_dt, status, balance, load_dt)
    SELECT 
        MD5(account_id) as account_key,
        account_type as acc_tp,
        TO_DATE(open_date, 'YYYY-MM-DD') as start_dt,
        status,
        CAST(balance AS BIGINT) as balance,
        NOW() as load_dt
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY account_id 
                ORDER BY TO_DATE(open_date, 'YYYY-MM-DD') DESC
            ) as rn
        FROM l0.stg_acc
        WHERE account_id IS NOT NULL AND account_id != ''
    ) ranked
    WHERE rn = 1;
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
