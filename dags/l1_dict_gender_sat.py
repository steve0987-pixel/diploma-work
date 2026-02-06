"""
DAG: l1_dict_gender_sat
Transforms data from l0.stg_gender into l1.dict_gender_sat
- dict_gender_key: MD5 hash of id as UUID
- dict_cd: id
- dict_name: name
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
    'l1_dict_gender_sat',
    default_args=default_args,
    description='Transform l0.stg_gender into l1.dict_gender_sat',
    schedule_interval=None,
    catchup=False,
)

def create_schema_and_table():
    """Create l1 schema and dict_gender_sat table if not exists"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    create_schema_sql = "CREATE SCHEMA IF NOT EXISTS l1;"
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS l1.dict_gender_sat (
        dict_gender_key TEXT,
        dict_cd TEXT,
        dict_name TEXT
    );
    """
    
    hook.run(create_schema_sql)
    hook.run(create_table_sql)

def transform_and_load():
    """Transform and load data from l0.stg_gender to l1.dict_gender_sat"""
    hook = PostgresHook(postgres_conn_id='pg_demo')
    
    # Truncate table before loading
    hook.run("TRUNCATE TABLE l1.dict_gender_sat;")
    
    # Transform and insert
    transform_sql = """
    INSERT INTO l1.dict_gender_sat (dict_gender_key, dict_cd, dict_name)
    SELECT 
        MD5(id) as dict_gender_key,
        id as dict_cd,
        name as dict_name
    FROM l0.stg_gender
    WHERE id IS NOT NULL AND id != '';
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
