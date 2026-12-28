from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator

from common.platform_helpers import PROJECT_ID, REGION, on_failure_alert

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": on_failure_alert,
}

with DAG(
    dag_id="ingest_daily_files",
    description="Daily synthetic file drop trigger (order_items, customers, fx_rates)",
    schedule="30 1 * * *",
    start_date=datetime(2026, 12, 26),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ingestion", "daily", "files"],
) as dag:
    generate_daily_files = CloudRunExecuteJobOperator(
        task_id="trigger_daily_file_drops",
        project_id=PROJECT_ID,
        region=REGION,
        job_name="file-generator",
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--logical-date={{ ds }}",
                        "--datasets=order_items,customers,fx_rates",
                    ]
                }
            ]
        },
    )