"""
DAG: l1_party_client_sat
Transforms data from l0.stg_part into l1.party_client_sat
- party_key: MD5 hash of party_id as UUID
- full_name: full_name
- birth_dt: birth_date as DATE
- gender_key: MD5 hash of gender as UUID
- passport_num: passport_no
- inn: tax_id
- city: city
- start_dt: registration_date as DATE
- client_tp: client_type
- load_dt: current timestamp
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
    'l1_party_client_sat',
    default_args=default_args,
    description='Transform l0.stg_part into l1.party_client_sat',
    schedule_interval=None,
    catchup=False,
)

def create_schema_and_table():
    """Create l1 schema and party_client_sat table if not exists"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    create_schema_sql = "CREATE SCHEMA IF NOT EXISTS l1;"
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS l1.party_client_sat (
        party_key TEXT,
        full_name TEXT,
        birth_dt DATE,
        gender_key TEXT,
        passport_num TEXT,
        inn TEXT,
        city TEXT,
        start_dt DATE,
        client_tp TEXT,
        load_dt TIMESTAMP WITH TIME ZONE
    );
    """
    
    hook.run(create_schema_sql)
    hook.run(create_table_sql)

def transform_and_load():
    """Transform and load data from l0.stg_part to l1.party_client_sat"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    # Truncate table before loading
    hook.run("TRUNCATE TABLE l1.party_client_sat;")
    
    # Transform and insert
    # - MD5 hash of party_id and gender as UUID format
    # - Convert dates: birth_date is YYYY-MM-DD, registration_date is DD.MM.YYYY
    transform_sql = """
    INSERT INTO l1.party_client_sat (party_key, full_name, birth_dt, gender_key, passport_num, inn, city, start_dt, client_tp, load_dt)
    SELECT 
        MD5(party_id) as party_key,
        full_name,
        TO_DATE(birth_date, 'YYYY-MM-DD') as birth_dt,
        MD5(gender) as gender_key,
        passport_no as passport_num,
        tax_id as inn,
        city,
        TO_DATE(registration_date, 'DD.MM.YYYY') as start_dt,
        client_type as client_tp,
        NOW() as load_dt
    FROM l0.stg_part
    WHERE party_id IS NOT NULL AND party_id != '';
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
