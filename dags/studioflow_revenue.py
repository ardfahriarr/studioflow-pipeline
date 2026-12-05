from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from lib.studioflow_common import (
    CONN_ID,
    clean_application_transactions,
    build_revenue_events,
    build_monthly_revenue_mart,
    check_revenue_reconciliation,
)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="studioflow_revenue",
    description="Build revenue events and monthly Finance reconciliation",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["studioflow", "revenue"],
) as dag:
    clean_transactions = PythonOperator(
        task_id="clean_application_transactions",
        python_callable=clean_application_transactions,
    )
    revenue_events = PythonOperator(
        task_id="build_revenue_events",
        python_callable=build_revenue_events,
    )
    monthly_mart = PythonOperator(
        task_id="build_monthly_revenue_mart",
        python_callable=build_monthly_revenue_mart,
    )
    reconciliation = PythonOperator(
        task_id="check_revenue_reconciliation",
        python_callable=check_revenue_reconciliation,
    )

    clean_transactions >> revenue_events >> monthly_mart >> reconciliation
