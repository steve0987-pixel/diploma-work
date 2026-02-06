"""
DAG: l0_stg_party
Loads data from party.csv into l0.stg_part table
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
    'l0_stg_party',
    default_args=default_args,
    description='Load party.csv into l0.stg_part',
    schedule_interval=None,
    catchup=False,
)

CSV_PATH = '/opt/airflow/mannual_src/party.csv'
FILE_NAME = 'party.csv'

def create_schema_and_table():
    """Create l0 schema and stg_part table if not exists"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    create_schema_sql = "CREATE SCHEMA IF NOT EXISTS l0;"
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS l0.stg_part (
        party_id TEXT,
        full_name TEXT,
        birth_date TEXT,
        gender TEXT,
        passport_no TEXT,
        tax_id TEXT,
        city TEXT,
        registration_date TEXT,
        client_type TEXT,
        segment TEXT,
        file_name TEXT,
        loaded_at TIMESTAMP
    );
    """
    
    hook.run(create_schema_sql)
    hook.run(create_table_sql)

def load_csv_to_postgres():
    """Load CSV data into stg_part table with technical columns"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    # Read CSV
    df = pd.read_csv(CSV_PATH, sep=';', dtype=str)
    
    # Add technical columns
    df['file_name'] = FILE_NAME
    df['loaded_at'] = datetime.now()
    
    # Truncate table before loading
    hook.run("TRUNCATE TABLE l0.stg_part;")
    
    # Insert data
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    for _, row in df.iterrows():
        insert_sql = """
        INSERT INTO l0.stg_part (party_id, full_name, birth_date, gender, passport_no, tax_id, city, registration_date, client_type, segment, file_name, loaded_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        cursor.execute(insert_sql, (
            row.get('party_id'),
            row.get('full_name'),
            row.get('birth_date'),
            row.get('gender'),
            row.get('passport_no'),
            row.get('tax_id'),
            row.get('city'),
            row.get('registration_date'),
            row.get('client_type'),
            row.get('segment'),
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
