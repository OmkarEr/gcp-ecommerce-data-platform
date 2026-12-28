from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator

from common.platform_helpers import PROJECT_ID, REGION, on_failure_alert

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": on_failure_alert,
}

with DAG(
    dag_id="ingest_orders_hourly",
    description="Hourly incremental extraction from orders-api using logical_date windows",
    schedule="5 * * * *",
    start_date=datetime(2026, 12, 26),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ingestion", "hourly", "orders"],
) as dag:
    extract_orders_hour = CloudRunExecuteJobOperator(
        task_id="extract_orders_hourly_window",
        project_id=PROJECT_ID,
        region=REGION,
        job_name="orders-extractor",
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--logical-date={{ data_interval_start.strftime('%Y-%m-%dT%H:%M:%SZ') }}",
                        "--window-hours=1",
                        "--run-id=ord-{{ ds_nodash }}-{{ ts_nodash }}",
                    ]
                }
            ]
        },
    )