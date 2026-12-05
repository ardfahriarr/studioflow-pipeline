"""StudioFlow DAG."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from lib.studioflow_common import (
    CONN_ID,
    build_capacity_mart,
)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="studioflow_capacity",
    description="Build unified capacity mart with versioned metric definitions",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["studioflow", "capacity"],
) as dag:
    capacity_mart = PythonOperator(
        task_id="build_capacity_mart",
        python_callable=build_capacity_mart,
    )
