import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

from fastapi import FastAPI, HTTPException, Request, Response
from google.cloud import bigquery


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": record.levelname,
            "service": "status-api",
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_fields"):
            payload.update(record.extra_fields)
        return json.dumps(payload)


handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("status-api")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

PROJECT_ID = os.environ["PROJECT_ID"]
OPS_DATASET = os.getenv("OPS_DATASET", "ops_audit")

bq_client = bigquery.Client(project=PROJECT_ID)

app = FastAPI(
    title="Data Product Status API",
    version="1.0.0",
    description="Metadata-driven dataset partition status (PROVISIONAL/FINAL) and freshness API.",
)


@app.get("/healthz")
def healthz() -> Dict[str, str]:
    return {"status": "ok", "service": "status-api"}


@app.get("/v1/datasets/{name}/partitions/{date}")
def get_partition_status(
    name: str,
    date: str,
    request: Request,
    response: Response,
) -> Dict[str, Any]:
    correlation_id = request.headers.get("X-Correlation-ID", str(uuid.uuid4()))
    response.headers["X-Correlation-ID"] = correlation_id

    query = f"""
        SELECT
            dataset_name,
            CAST(partition_date AS STRING) AS partition_date,
            status,
            last_refresh_time,
            row_counts_json,
            data_quality_result,
            pipeline_run_id,
            notes
        FROM `{PROJECT_ID}.{OPS_DATASET}.partition_status`
        WHERE dataset_name = @dataset_name
          AND partition_date = DATE(@partition_date)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY dataset_name, partition_date ORDER BY last_refresh_time DESC) = 1
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("dataset_name", "STRING", name),
            bigquery.ScalarQueryParameter("partition_date", "STRING", date),
        ]
    )
    rows = list(bq_client.query(query, job_config=job_config).result())
    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"No pipeline metadata found for dataset='{name}' partition='{date}'",
        )

    row = rows[0]
    row_counts = json.loads(row["row_counts_json"]) if row["row_counts_json"] else {}
    result = {
        "dataset": row["dataset_name"],
        "partition_date": row["partition_date"],
        "status": row["status"],
        "last_refresh_time": row["last_refresh_time"].isoformat(),
        "row_counts": row_counts,
        "data_quality_result": row["data_quality_result"],
        "pipeline_run_id": row["pipeline_run_id"],
        "notes": row["notes"],
    }
    logger.info("Served partition status", extra={"extra_fields": {"correlation_id": correlation_id, "dataset": name, "date": date, "status": row["status"]}})
    return result


@app.get("/v1/datasets/{name}/freshness")
def get_dataset_freshness(name: str, request: Request, response: Response) -> Dict[str, Any]:
    correlation_id = request.headers.get("X-Correlation-ID", str(uuid.uuid4()))
    response.headers["X-Correlation-ID"] = correlation_id

    query = f"""
        SELECT
            dataset_name,
            CAST(MAX(partition_date) AS STRING) AS latest_partition_date,
            CAST(MAX(IF(status = 'FINAL', partition_date, NULL)) AS STRING) AS latest_final_date,
            MAX(last_refresh_time) AS last_refresh_time,
            TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(last_refresh_time), MINUTE) AS minutes_since_refresh
        FROM `{PROJECT_ID}.{OPS_DATASET}.partition_status`
        WHERE dataset_name = @dataset_name
        GROUP BY dataset_name
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("dataset_name", "STRING", name)]
    )
    rows = list(bq_client.query(query, job_config=job_config).result())
    if not rows:
        raise HTTPException(status_code=404, detail=f"Dataset '{name}' has no recorded runs")

    row = rows[0]
    return {
        "dataset": row["dataset_name"],
        "latest_partition_date": row["latest_partition_date"],
        "latest_final_date": row["latest_final_date"],
        "last_refresh_time": row["last_refresh_time"].isoformat(),
        "minutes_since_refresh": row["minutes_since_refresh"],
    }


@app.get("/v1/freshness")
def list_all_freshness() -> Dict[str, List[Dict[str, Any]]]:
    query = f"""
        SELECT
            dataset_name,
            CAST(MAX(partition_date) AS STRING) AS latest_partition_date,
            CAST(MAX(IF(status = 'FINAL', partition_date, NULL)) AS STRING) AS latest_final_date,
            MAX(last_refresh_time) AS last_refresh_time,
            TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(last_refresh_time), MINUTE) AS minutes_since_refresh
        FROM `{PROJECT_ID}.{OPS_DATASET}.partition_status`
        GROUP BY dataset_name
        ORDER BY dataset_name
    """
    items = []
    for row in bq_client.query(query).result():
        items.append(
            {
                "dataset": row["dataset_name"],
                "latest_partition_date": row["latest_partition_date"],
                "latest_final_date": row["latest_final_date"],
                "last_refresh_time": row["last_refresh_time"].isoformat(),
                "minutes_since_refresh": row["minutes_since_refresh"],
            }
        )
    return {"datasets": items}