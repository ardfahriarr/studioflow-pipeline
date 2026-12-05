"""StudioFlow DAG."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from lib.studioflow_common import (
    CONN_ID,
    validate_source_files,
    create_raw_tables,
    load_raw_data,
    check_raw_data,
)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="studioflow_ingestion",
    description="Validate and load StudioFlow CSV files into PostgreSQL raw schema",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["studioflow", "ingestion"],
) as dag:
    validate_files = PythonOperator(
        task_id="validate_source_files",
        python_callable=validate_source_files,
    )
    create_raw = PythonOperator(
        task_id="create_raw_tables",
        python_callable=create_raw_tables,
    )
    load_raw = PythonOperator(
        task_id="load_raw_data",
        python_callable=load_raw_data,
    )
    check_raw = PythonOperator(
        task_id="check_raw_data",
        python_callable=check_raw_data,
    )

    validate_files >> create_raw >> load_raw >> check_raw
