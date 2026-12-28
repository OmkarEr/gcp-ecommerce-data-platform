import json
import logging
import os
import urllib.parse
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

try:
    from airflow.exceptions import AirflowException
except ImportError:
    class AirflowException(RuntimeError):
        pass

from google.cloud import bigquery

PROJECT_ID = os.getenv("PROJECT_ID", "ecom-de-l3-2612281039")
REGION = os.getenv("REGION", "us-central1")
RAW_BUCKET = os.getenv("RAW_BUCKET", f"{PROJECT_ID}-raw")
PROCESSED_BUCKET = os.getenv("PROCESSED_BUCKET", f"{PROJECT_ID}-processed")
QUARANTINE_BUCKET = os.getenv("QUARANTINE_BUCKET", f"{PROJECT_ID}-quarantine")
ARTIFACTS_BUCKET = os.getenv("ARTIFACTS_BUCKET", f"{PROJECT_ID}-artifacts")

logger = logging.getLogger("airflow.ecom_platform")


def on_failure_alert(context: Dict[str, Any]) -> None:
    """Emit actionable structured error alert for Cloud Monitoring alert policies."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    logical_date = str(context.get("logical_date", "unknown_date"))
    exception = str(context.get("exception", "Unknown failure"))
    log_url = ti.log_url if ti else ""

    query_filter = urllib.parse.quote(f'resource.type="gce_instance" "{dag_id}" "{task_id}"')
    gcp_log_link = f"https://console.cloud.google.com/logs/query;query={query_filter}?project={PROJECT_ID}"

    alert_payload = {
        "event": "AIRFLOW_TASK_FAILURE",
        "severity": "ERROR",
        "dag_id": dag_id,
        "task_id": task_id,
        "logical_date": logical_date,
        "error": exception[:500],
        "airflow_log_url": log_url,
        "gcp_logs_explorer_url": gcp_log_link,
    }
    logger.error("PIPELINE_FAILURE_ALERT: %s", json.dumps(alert_payload))


def run_bigquery_dq_gates(run_id: str, partition_date: str) -> None:
    """Execute 7 BigQuery DQ checks before publishing marts; persist results in ops_audit.dq_results."""
    client = bigquery.Client(project=PROJECT_ID)

    checks: List[Dict[str, Any]] = [
        {
            "table_name": "curated.fact_orders",
            "rule_name": "uniqueness_order_id",
            "severity": "BLOCKER",
            "sql": f"SELECT COUNT(*) - COUNT(DISTINCT order_id) AS val FROM `{PROJECT_ID}.curated.fact_orders`",
            "op": "eq",
            "threshold": 0.0,
        },
        {
            "table_name": "curated.fact_orders",
            "rule_name": "not_null_customer_token_and_amount",
            "severity": "BLOCKER",
            "sql": f"SELECT COUNTIF(customer_token IS NULL OR order_total_usd IS NULL) AS val FROM `{PROJECT_ID}.curated.fact_orders`",
            "op": "eq",
            "threshold": 0.0,
        },
        {
            "table_name": "curated.fact_orders",
            "rule_name": "non_negative_order_total_usd",
            "severity": "BLOCKER",
            "sql": f"SELECT COUNTIF(order_total_usd < 0) AS val FROM `{PROJECT_ID}.curated.fact_orders`",
            "op": "eq",
            "threshold": 0.0,
        },
        {
            "table_name": "curated.fact_orders",
            "rule_name": "referential_integrity_dim_customer",
            "severity": "BLOCKER",
            "sql": f"""
                SELECT COUNT(*) AS val
                FROM `{PROJECT_ID}.curated.fact_orders` o
                LEFT JOIN `{PROJECT_ID}.curated.dim_customer` d
                  ON o.customer_token = d.customer_token AND d.is_current = TRUE
                WHERE d.customer_token IS NULL
            """,
            "op": "eq",
            "threshold": 0.0,
        },
        {
            "table_name": "curated.order_reconciliation",
            "rule_name": "reconciliation_coverage_non_empty",
            "severity": "BLOCKER",
            "sql": f"SELECT COUNT(*) AS val FROM `{PROJECT_ID}.curated.order_reconciliation`",
            "op": "gt",
            "threshold": 0.0,
        },
        {
            "table_name": "curated.fact_orders",
            "rule_name": "freshness_max_updated_lag_hours",
            "severity": "WARN",
            "sql": f"SELECT COALESCE(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(updated_at), HOUR), 0) AS val FROM `{PROJECT_ID}.curated.fact_orders`",
            "op": "lte",
            "threshold": 48.0,
        },
        {
            "table_name": "curated.fact_orders",
            "rule_name": "volume_anomaly_positive_orders",
            "severity": "BLOCKER",
            "sql": f"SELECT COUNT(*) AS val FROM `{PROJECT_ID}.curated.fact_orders`",
            "op": "gt",
            "threshold": 0.0,
        },
    ]

    rows_to_insert = []
    blockers_failed = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for chk in checks:
        res = list(client.query(chk["sql"]).result())[0]
        val = float(res["val"])
        thresh = float(chk["threshold"])
        if chk["op"] == "eq":
            passed = val == thresh
        elif chk["op"] == "gt":
            passed = val > thresh
        else:
            passed = val <= thresh

        rows_to_insert.append(
            {
                "check_id": f"dq-{uuid.uuid4().hex[:12]}",
                "run_id": run_id,
                "partition_date": partition_date,
                "table_name": chk["table_name"],
                "rule_name": chk["rule_name"],
                "severity": chk["severity"],
                "passed": passed,
                "metric_value": val,
                "threshold_value": thresh,
                "checked_at": now_iso,
            }
        )
        if not passed and chk["severity"] == "BLOCKER":
            blockers_failed.append(f"{chk['rule_name']} (observed={val}, expected {chk['op']} {thresh})")

    errors = client.insert_rows_json(f"{PROJECT_ID}.ops_audit.dq_results", rows_to_insert)
    if errors:
        raise AirflowException(f"Failed to persist DQ results to ops_audit.dq_results: {errors}")

    if blockers_failed:
        raise AirflowException(f"DQ GATE BLOCKED PUBLISH for {partition_date}: {blockers_failed}")


def publish_partition_metadata(
    run_id: str,
    partition_date: str,
    status: str,
    dq_result: str,
    notes: str,
) -> None:
    """Update ops_audit.partition_status dynamically so status-api serves live metadata."""
    client = bigquery.Client(project=PROJECT_ID)
    counts_query = f"""
        SELECT
          (SELECT COUNT(*) FROM `{PROJECT_ID}.curated.fact_orders` WHERE order_date = DATE('{partition_date}')) AS orders_cnt,
          (SELECT COUNT(*) FROM `{PROJECT_ID}.curated.fact_order_items` WHERE order_date = DATE('{partition_date}')) AS items_cnt,
          (SELECT COUNT(*) FROM `{PROJECT_ID}.curated.dim_customer` WHERE is_current = TRUE) AS customers_cnt
    """
    cnt_row = list(client.query(counts_query).result())[0]
    counts_json = json.dumps(
        {
            "fact_orders": int(cnt_row["orders_cnt"]),
            "fact_order_items": int(cnt_row["items_cnt"]),
            "dim_customer": int(cnt_row["customers_cnt"]),
        }
    )

    datasets = ["curated.fact_orders", "marts.mart_daily_sales_by_region", "marts.vw_ops_hourly_orders"]
    rows = [
        {
            "dataset_name": ds_name,
            "partition_date": partition_date,
            "status": status,
            "last_refresh_time": datetime.now(timezone.utc).isoformat(),
            "row_counts_json": counts_json,
            "data_quality_result": dq_result,
            "pipeline_run_id": run_id,
            "notes": notes,
        }
        for ds_name in datasets
    ]
    errors = client.insert_rows_json(f"{PROJECT_ID}.ops_audit.partition_status", rows)
    if errors:
        raise AirflowException(f"Failed to write partition_status: {errors}")