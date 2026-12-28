import hashlib
import hmac
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from google.cloud import bigquery, secretmanager, storage

from common.platform_helpers import (
    PROCESSED_BUCKET,
    PROJECT_ID,
    QUARANTINE_BUCKET,
    RAW_BUCKET,
    on_failure_alert,
)


def compute_customer_token(customer_id: str) -> str:
    sm = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/pii-hmac-key/versions/latest"
    hmac_key = sm.access_secret_version(request={"name": name}).payload.data.decode("utf-8")
    digest = hmac.new(hmac_key.encode("utf-8"), customer_id.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"TOK-{digest[:32]}"


def execute_customer_erasure(**context: Any) -> Dict[str, Any]:
    customer_id = context["params"]["customer_id"].strip()
    if not customer_id:
        raise ValueError("customer_id parameter is required")

    customer_token = compute_customer_token(customer_id)
    unlinked_token = f"DELETED-{hashlib.sha256(customer_token.encode()).hexdigest()[:24]}"
    requested_at = datetime.now(timezone.utc).isoformat()

    gcs = storage.Client(project=PROJECT_ID)
    bq = bigquery.Client(project=PROJECT_ID)

    # 1. Scrub raw GCS landing files containing customer_id
    raw_scrubbed_files = 0
    for blob in gcs.list_blobs(RAW_BUCKET, prefix="landing/"):
        if blob.name.endswith((".csv", ".json")):
            text = blob.download_as_text()
            if customer_id in text:
                redacted = text.replace(customer_id, "[REDACTED]")
                blob.upload_from_string(redacted, content_type=blob.content_type or "text/plain")
                raw_scrubbed_files += 1

    # 2. Scrub quarantine GCS objects containing customer_id or customer_token
    quarantine_deleted_blobs = 0
    for blob in gcs.list_blobs(QUARANTINE_BUCKET):
        raw_bytes = blob.download_as_bytes()
        if customer_id.encode("utf-8") in raw_bytes or customer_token.encode("utf-8") in raw_bytes:
            blob.delete()
            quarantine_deleted_blobs += 1

    # 3. Remove processed Parquet partitions referencing customer_token (rebuilt on replay)
    processed_deleted_blobs = 0
    for blob in gcs.list_blobs(PROCESSED_BUCKET):
        if blob.name.endswith(".parquet"):
            if customer_token.encode("utf-8") in blob.download_as_bytes():
                blob.delete()
                processed_deleted_blobs += 1

    # 4. Purge PII Vault row & sever token linkability across Curated tables
    dml_statements = [
        f"""
        UPDATE `{PROJECT_ID}.pii_vault.customer_pii`
        SET name = NULL, email = NULL, phone = NULL, address = NULL,
            customer_token = '{unlinked_token}', is_deleted = TRUE, updated_at = CURRENT_TIMESTAMP()
        WHERE customer_id = '{customer_id}'
        """,
        f"""
        UPDATE `{PROJECT_ID}.curated.dim_customer`
        SET customer_token = '{unlinked_token}', marketing_consent = 'N',
            is_deleted = TRUE, is_current = FALSE, effective_to = CURRENT_TIMESTAMP()
        WHERE customer_token = '{customer_token}'
        """,
        f"""
        UPDATE `{PROJECT_ID}.curated.fact_orders`
        SET customer_token = '{unlinked_token}'
        WHERE customer_token = '{customer_token}'
        """,
        f"""
        UPDATE `{PROJECT_ID}.curated.fact_order_items`
        SET customer_token = '{unlinked_token}'
        WHERE customer_token = '{customer_token}'
        """,
        f"""
        UPDATE `{PROJECT_ID}.curated.order_reconciliation`
        SET customer_token = '{unlinked_token}'
        WHERE customer_token = '{customer_token}'
        """,
    ]
    for stmt in dml_statements:
        bq.query(stmt).result()

    completed_at = datetime.now(timezone.utc).isoformat()
    evidence = {
        "request_id": f"del-{uuid.uuid4().hex[:12]}",
        "customer_id": customer_id,
        "original_token": customer_token,
        "replacement_unlinked_token": unlinked_token,
        "layers_processed": {
            "raw_gcs_scrubbed_files": raw_scrubbed_files,
            "quarantine_gcs_deleted_objects": quarantine_deleted_blobs,
            "processed_gcs_deleted_parquets": processed_deleted_blobs,
            "pii_vault": "PII nullified and is_deleted=TRUE",
            "curated_and_marts": "Token unlinked and removed from vw_marketing_audience",
        },
        "residual_retention_note": (
            "BigQuery Time Travel retains prior table snapshots for 7 days (fail-safe +7 days); "
            "GCS raw bucket lifecycle purges archived object versions within 3 days."
        ),
    }

    bq.insert_rows_json(
        f"{PROJECT_ID}.ops_audit.deletion_requests",
        [
            {
                "request_id": evidence["request_id"],
                "customer_id": customer_id,
                "customer_token": customer_token,
                "requested_at": requested_at,
                "completed_at": completed_at,
                "evidence_json": json.dumps(evidence),
            }
        ],
    )
    return evidence


with DAG(
    dag_id="privacy_deletion_workflow",
    description="GDPR/Privacy right-to-erasure workflow across GCS and BigQuery with evidence logging",
    schedule=None,
    start_date=datetime(2026, 12, 26),
    catchup=False,
    params={"customer_id": Param("CUST-000010", type="string")},
    default_args={
        "owner": "security-governance",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": on_failure_alert,
    },
    tags=["governance", "privacy", "gdpr"],
) as dag:
    purge_customer = PythonOperator(
        task_id="purge_and_unlink_customer_across_layers",
        python_callable=execute_customer_erasure,
    )