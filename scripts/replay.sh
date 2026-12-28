#!/usr/bin/env bash
set -euo pipefail

# Single-command replay from the raw GCS layer for a specific business date or full history.
# Usage: ./scripts/replay.sh 2026-12-27 [lookback_days]

RUN_DATE="${1:?Usage: $0 <YYYY-MM-DD> [lookback_days]}"
LOOKBACK_DAYS="${2:-7}"
PROJECT_ID="ecom-de-l3-2612281039"
REGION="us-central1"
RUN_ID="replay-${RUN_DATE//-/}-$(date +%H%M%S)"

echo "[1/4] Submitting Dataproc Serverless replay batch for ${RUN_DATE} (lookback=${LOOKBACK_DAYS}d, run_id=${RUN_ID})..."
gcloud dataproc batches submit pyspark \
  "gs://${PROJECT_ID}-artifacts/spark/etl_job.py" \
  --region="${REGION}" \
  --service-account="sa-spark-processor@${PROJECT_ID}.iam.gserviceaccount.com" \
  --deps-bucket="${PROJECT_ID}-artifacts" \
  --properties="spark.executor.instances=2,spark.driver.cores=4,spark.executor.cores=4" \
  -- \
  --project-id="${PROJECT_ID}" \
  --raw-bucket="${PROJECT_ID}-raw" \
  --processed-bucket="${PROJECT_ID}-processed" \
  --quarantine-bucket="${PROJECT_ID}-quarantine" \
  --contracts-dir="gs://${PROJECT_ID}-artifacts/contracts" \
  --run-date="${RUN_DATE}" \
  --lookback-days="${LOOKBACK_DAYS}" \
  --run-id="${RUN_ID}"

echo "[2/4] Merging curated SCD2 dimensions and fact tables..."
bq query --use_legacy_sql=false --parameter="run_id:STRING:${RUN_ID}" < sql/marts/01_curated_merge.sql

echo "[3/4] Rebuilding all 8 analytics marts and views..."
bq query --use_legacy_sql=false --parameter="run_date:DATE:${RUN_DATE}" < sql/marts/02_build_marts.sql

echo "[4/4] Replay completed for ${RUN_DATE} (run_id=${RUN_ID})."