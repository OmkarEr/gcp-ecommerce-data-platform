import base64
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException, Query, Request, Response
from google.cloud import bigquery


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": record.levelname,
            "service": "pii-lookup",
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_fields"):
            payload.update(record.extra_fields)
        return json.dumps(payload)


handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("pii-lookup")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

PROJECT_ID = os.environ["PROJECT_ID"]
VAULT_DATASET = os.getenv("VAULT_DATASET", "pii_vault")
OPS_DATASET = os.getenv("OPS_DATASET", "ops_audit")

bq_client = bigquery.Client(project=PROJECT_ID)

app = FastAPI(
    title="Restricted Support PII Lookup Service",
    version="1.0.0",
    description="IAM-authenticated single-customer PII lookup with mandatory BigQuery audit logging.",
)


def extract_iam_caller(request: Request) -> str:
    """Extract caller email/sub from OIDC JWT verified by Cloud Run IAM proxy."""
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        token = auth_header.split(" ", 1)[1].strip()
        parts = token.split(".")
        if len(parts) >= 2:
            try:
                padded = parts[1] + "=" * (-len(parts[1]) % 4)
                claims = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
                return claims.get("email") or claims.get("sub") or "unknown-iam-principal"
            except Exception:
                pass
    return request.headers.get("X-Goog-Authenticated-User-Email", "unauthenticated-caller")


def write_audit_record(
    audit_id: str,
    caller_identity: str,
    customer_id: str,
    reason: str,
    outcome: str,
    correlation_id: str,
) -> None:
    insert_sql = f"""
        INSERT INTO `{PROJECT_ID}.{OPS_DATASET}.pii_access_audit`
        (audit_id, accessed_at, caller_identity, customer_id, reason, outcome, correlation_id)
        VALUES (@audit_id, CURRENT_TIMESTAMP(), @caller_identity, @customer_id, @reason, @outcome, @correlation_id)
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("audit_id", "STRING", audit_id),
            bigquery.ScalarQueryParameter("caller_identity", "STRING", caller_identity),
            bigquery.ScalarQueryParameter("customer_id", "STRING", customer_id),
            bigquery.ScalarQueryParameter("reason", "STRING", reason),
            bigquery.ScalarQueryParameter("outcome", "STRING", outcome),
            bigquery.ScalarQueryParameter("correlation_id", "STRING", correlation_id),
        ]
    )
    bq_client.query(insert_sql, job_config=job_config).result()


@app.get("/healthz")
def healthz() -> Dict[str, str]:
    return {"status": "ok", "service": "pii-lookup"}


@app.get("/v1/customers/{customer_id}")
def lookup_customer_pii(
    customer_id: str,
    request: Request,
    response: Response,
    reason: Optional[str] = Query("support-inquiry", description="Support ticket or justification"),
) -> Dict[str, Any]:
    correlation_id = request.headers.get("X-Correlation-ID", str(uuid.uuid4()))
    response.headers["X-Correlation-ID"] = correlation_id
    audit_id = f"aud-{uuid.uuid4().hex[:12]}"
    caller_identity = extract_iam_caller(request)

    lookup_sql = f"""
        SELECT customer_id, name, email, phone, address, is_deleted
        FROM `{PROJECT_ID}.{VAULT_DATASET}.customer_pii`
        WHERE customer_id = @customer_id
        LIMIT 1
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("customer_id", "STRING", customer_id)]
    )
    rows = list(bq_client.query(lookup_sql, job_config=job_config).result())

    if not rows:
        write_audit_record(audit_id, caller_identity, customer_id, reason or "support-inquiry", "NOT_FOUND", correlation_id)
        logger.warning("PII lookup not found", extra={"extra_fields": {"audit_id": audit_id, "caller": caller_identity, "customer_id": customer_id}})
        raise HTTPException(status_code=404, detail=f"Customer '{customer_id}' not found")

    row = rows[0]
    if row["is_deleted"]:
        write_audit_record(audit_id, caller_identity, customer_id, reason or "support-inquiry", "REDACTED_DELETED", correlation_id)
        logger.warning("PII lookup blocked for deleted customer", extra={"extra_fields": {"audit_id": audit_id, "caller": caller_identity, "customer_id": customer_id}})
        raise HTTPException(status_code=404, detail=f"Customer '{customer_id}' record has been purged per privacy request")

    write_audit_record(audit_id, caller_identity, customer_id, reason or "support-inquiry", "SUCCESS", correlation_id)
    logger.info("PII lookup succeeded and audited", extra={"extra_fields": {"audit_id": audit_id, "caller": caller_identity, "customer_id": customer_id}})

    return {
        "customer_id": row["customer_id"],
        "name": row["name"],
        "email": row["email"],
        "phone": row["phone"],
        "address": row["address"],
        "audit_id": audit_id,
    }