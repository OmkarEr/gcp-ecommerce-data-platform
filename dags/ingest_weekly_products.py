from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator

from common.platform_helpers import PROJECT_ID, REGION, on_failure_alert

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": on_failure_alert,
}

with DAG(
    dag_id="ingest_weekly_products",
    description="Weekly Sunday product catalog snapshot trigger",
    schedule="0 1 * * 0",
    start_date=datetime(2026, 12, 26),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ingestion", "weekly", "products"],
) as dag:
    generate_weekly_products = CloudRunExecuteJobOperator(
        task_id="trigger_weekly_products_snapshot",
        project_id=PROJECT_ID,
        region=REGION,
        job_name="file-generator",
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--logical-date={{ ds }}",
                        "--datasets=products",
                    ]
                }
            ]
        },
    )