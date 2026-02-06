"""
DAG: l0_stg_acc
Loads data from account.csv into l0.stg_acc table
Adds technical columns: file_name, loaded_at
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd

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
    'l0_stg_acc',
    default_args=default_args,
    description='Load account.csv into l0.stg_acc',
    schedule_interval=None,
    catchup=False,
)

CSV_PATH = '/opt/airflow/mannual_src/account.csv'
FILE_NAME = 'account.csv'

def create_schema_and_table():
    """Create l0 schema and stg_acc table if not exists"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    create_schema_sql = "CREATE SCHEMA IF NOT EXISTS l0;"
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS l0.stg_acc (
        account_id TEXT,
        party_id TEXT,
        account_type TEXT,
        currency TEXT,
        open_date TEXT,
        status TEXT,
        balance TEXT,
        file_name TEXT,
        loaded_at TIMESTAMP
    );
    """
    
    hook.run(create_schema_sql)
    hook.run(create_table_sql)

def load_csv_to_postgres():
    """Load CSV data into stg_acc table with technical columns"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    # Read CSV
    df = pd.read_csv(CSV_PATH, sep=';', dtype=str)
    
    # Add technical columns
    df['file_name'] = FILE_NAME
    df['loaded_at'] = datetime.now()
    
    # Truncate table before loading
    hook.run("TRUNCATE TABLE l0.stg_acc;")
    
    # Insert data
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    for _, row in df.iterrows():
        insert_sql = """
        INSERT INTO l0.stg_acc (account_id, party_id, account_type, currency, open_date, status, balance, file_name, loaded_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        cursor.execute(insert_sql, (
            row.get('account_id'),
            row.get('party_id'),
            row.get('account_type'),
            row.get('currency'),
            row.get('open_date'),
            row.get('status'),
            row.get('balance'),
            row['file_name'],
            row['loaded_at']
        ))
    
    conn.commit()
    cursor.close()
    conn.close()

create_schema_task = PythonOperator(
    task_id='create_schema_and_table',
    python_callable=create_schema_and_table,
    dag=dag,
)

load_data_task = PythonOperator(
    task_id='load_csv_to_postgres',
    python_callable=load_csv_to_postgres,
    dag=dag,
)

create_schema_task >> load_data_task
