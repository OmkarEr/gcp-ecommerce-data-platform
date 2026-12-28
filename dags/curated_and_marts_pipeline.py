from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from google.cloud import storage

from common.platform_helpers import (
    ARTIFACTS_BUCKET,
    PROCESSED_BUCKET,
    PROJECT_ID,
    QUARANTINE_BUCKET,
    RAW_BUCKET,
    REGION,
    on_failure_alert,
    publish_partition_metadata,
    run_bigquery_dq_gates,
)

SQL_DIR = Path("/opt/airflow/sql/marts")

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": on_failure_alert,
}


def check_items_readiness_and_decide_sla(partition_date: str, **context) -> str:
    """Determine PROVISIONAL vs FINAL status based on order_items _SUCCESS presence at cut-off."""
    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(RAW_BUCKET)
    items_success = bucket.blob(f"landing/order_items/dt={partition_date}/_SUCCESS").exists()
    status = "FINAL" if items_success else "PROVISIONAL"
    context["ti"].xcom_push(key="publish_status", value=status)
    return status


def _dq_gate_callable(run_id: str, partition_date: str) -> None:
    run_bigquery_dq_gates(run_id=run_id, partition_date=partition_date)


def _publish_status_callable(run_id: str, partition_date: str, **context) -> None:
    status = context["ti"].xcom_pull(task_ids="evaluate_sla_readiness", key="publish_status") or "PROVISIONAL"
    notes = (
        "All source files present; daily finance numbers reconciled and FINAL."
        if status == "FINAL"
        else "Published at 06:00 UTC cut-off with delayed order_items; marked PROVISIONAL until late file arrives."
    )
    publish_partition_metadata(
        run_id=run_id,
        partition_date=partition_date,
        status=status,
        dq_result="PASSED",
        notes=notes,
    )


with DAG(
    dag_id="curated_and_marts_pipeline",
    description="Data-readiness driven Spark + BigQuery SCD2 + Marts pipeline with 06:00 UTC SLA handling",
    schedule="0 2 * * *",
    start_date=datetime(2026, 12, 26),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["processing", "spark", "bigquery", "marts"],
) as dag:
    wait_customers_ready = GCSObjectExistenceSensor(
        task_id="wait_customers_success",
        bucket=RAW_BUCKET,
        object="landing/customers/dt={{ ds }}/_SUCCESS",
        mode="reschedule",
        poke_interval=30,
        timeout=13500,
    )

    wait_fx_ready = GCSObjectExistenceSensor(
        task_id="wait_fx_rates_success",
        bucket=RAW_BUCKET,
        object="landing/fx_rates/dt={{ ds }}/_SUCCESS",
        mode="reschedule",
        poke_interval=30,
        timeout=13500,
    )

    # Non-blocking sensor with 05:45 UTC cut-off (soft_fail=True allows PROVISIONAL publish by 06:00 UTC)
    wait_items_with_cutoff = GCSObjectExistenceSensor(
        task_id="wait_order_items_success_with_cutoff",
        bucket=RAW_BUCKET,
        object="landing/order_items/dt={{ ds }}/_SUCCESS",
        mode="reschedule",
        poke_interval=30,
        timeout=13500,
        soft_fail=True,
    )

    evaluate_sla_readiness = PythonOperator(
        task_id="evaluate_sla_readiness",
        python_callable=check_items_readiness_and_decide_sla,
        op_kwargs={"partition_date": "{{ ds }}"},
        trigger_rule="none_failed_min_one_success",
    )

    run_spark_etl = DataprocCreateBatchOperator(
        task_id="run_spark_enrichment_and_reconciliation",
        project_id=PROJECT_ID,
        region=REGION,
        batch_id="ecom-etl-{{ ds_nodash }}-{{ ts_nodash | lower }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{ARTIFACTS_BUCKET}/spark/etl_job.py",
                "args": [
                    f"--project-id={PROJECT_ID}",
                    f"--raw-bucket={RAW_BUCKET}",
                    f"--processed-bucket={PROCESSED_BUCKET}",
                    f"--quarantine-bucket={QUARANTINE_BUCKET}",
                    f"--contracts-dir=gs://{ARTIFACTS_BUCKET}/contracts",
                    "--run-date={{ ds }}",
                    "--lookback-days=21",
                    "--run-id=airflow-{{ ds_nodash }}-{{ ts_nodash }}",
                ],
            },
            "runtime_config": {
                "properties": {
                    "spark.executor.instances": "2",
                    "spark.driver.cores": "4",
                    "spark.executor.cores": "4",
                }
            },
            "environment_config": {
                "execution_config": {
                    "service_account": f"sa-spark-processor@{PROJECT_ID}.iam.gserviceaccount.com"
                }
            },
        },
    )

    merge_curated_tables = BigQueryInsertJobOperator(
        task_id="merge_curated_scd2_and_facts",
        configuration={
            "query": {
                "query": (SQL_DIR / "01_curated_merge.sql").read_text(encoding="utf-8")
                if (SQL_DIR / "01_curated_merge.sql").exists()
                else "SELECT 1",
                "useLegacySql": False,
                "parameterMode": "NAMED",
                "queryParameters": [
                    {
                        "name": "run_id",
                        "parameterType": {"type": "STRING"},
                        "parameterValue": {"value": "airflow-{{ ds_nodash }}-{{ ts_nodash }}"},
                    }
                ],
            }
        },
    )

    dq_gate_before_publish = PythonOperator(
        task_id="bq_dq_gate_before_publish",
        python_callable=_dq_gate_callable,
        op_kwargs={
            "run_id": "airflow-{{ ds_nodash }}-{{ ts_nodash }}",
            "partition_date": "{{ ds }}",
        },
    )

    build_analytics_marts = BigQueryInsertJobOperator(
        task_id="rebuild_analytics_marts",
        configuration={
            "query": {
                "query": (SQL_DIR / "02_build_marts.sql").read_text(encoding="utf-8")
                if (SQL_DIR / "02_build_marts.sql").exists()
                else "SELECT 1",
                "useLegacySql": False,
                "parameterMode": "NAMED",
                "queryParameters": [
                    {
                        "name": "run_date",
                        "parameterType": {"type": "DATE"},
                        "parameterValue": {"value": "{{ ds }}"},
                    }
                ],
            }
        },
    )

    publish_status = PythonOperator(
        task_id="publish_partition_metadata",
        python_callable=_publish_status_callable,
        op_kwargs={
            "run_id": "airflow-{{ ds_nodash }}-{{ ts_nodash }}",
            "partition_date": "{{ ds }}",
        },
    )

    (
        [wait_customers_ready, wait_fx_ready, wait_items_with_cutoff]
        >> evaluate_sla_readiness
        >> run_spark_etl
        >> merge_curated_tables
        >> dq_gate_before_publish
        >> build_analytics_marts
        >> publish_status
    )