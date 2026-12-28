#!/usr/bin/env bash
set -euo pipefail

# Complete infrastructure teardown command to stop all GCP billing immediately.
# Usage: ./scripts/teardown.sh [PROJECT_ID]

PROJECT_ID="${1:-ecom-de-l3-2612281039}"
REGION="us-central1"

echo "=== [1/3] Cancelling any active Dataproc Serverless batches ==="
for batch in $(gcloud dataproc batches list --region="${REGION}" --filter="state=RUNNING OR state=PENDING" --format="value(name)" 2>/dev/null || true); do
  gcloud dataproc batches cancel "${batch}" --region="${REGION}" --quiet || true
done

echo "=== [2/3] Destroying all Terraform-managed GCP resources ==="
cd infra
terraform destroy -auto-approve
cd ..

echo "=== [3/3] Removing Terraform remote state bucket ==="
gcloud storage rm -r "gs://${PROJECT_ID}-tfstate" || true

echo "Teardown complete. All compute, storage, Cloud Run, BigQuery, and monitoring resources removed."