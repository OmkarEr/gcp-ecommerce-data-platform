#!/usr/bin/env bash
set -euo pipefail

# One-command deployment from an empty GCP project (target runtime: < 20 minutes).
# Usage: ./scripts/deploy.sh <PROJECT_ID> <ALERT_EMAIL> <ADMIN_USER_EMAIL>

PROJECT_ID="${1:-ecom-de-l3-2612281039}"
ALERT_EMAIL="${2:-omkaranjana@gmail.com}"
ADMIN_USER_EMAIL="${3:-kumar.anil.omkar@gmail.com}"
REGION="us-central1"
REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/ecom-platform"

echo "=== [1/6] Configuring project & Terraform state bucket ==="
gcloud config set project "${PROJECT_ID}"
export GOOGLE_CLOUD_PROJECT="${PROJECT_ID}"
export CLOUDSDK_CORE_PROJECT="${PROJECT_ID}"
export GOOGLE_OAUTH_ACCESS_TOKEN=$(gcloud auth print-access-token)
gcloud services enable storage.googleapis.com cloudresourcemanager.googleapis.com serviceusage.googleapis.com
gcloud storage buckets describe "gs://${PROJECT_ID}-tfstate" >/dev/null 2>&1 || {
  gcloud storage buckets create "gs://${PROJECT_ID}-tfstate" --location="${REGION}" --uniform-bucket-level-access
  gcloud storage buckets update "gs://${PROJECT_ID}-tfstate" --versioning
}

cat <<EOF > infra/terraform.tfvars
project_id       = "${PROJECT_ID}"
region           = "${REGION}"
bq_location      = "US"
alert_email      = "${ALERT_EMAIL}"
admin_user_email = "${ADMIN_USER_EMAIL}"
EOF

echo "=== [2/6] Provisioning base GCP infrastructure (Artifact Registry, Buckets, Secrets, IAM, BQ) ==="
cd infra
terraform init -reconfigure
terraform apply -auto-approve \
  -target=google_project_service.apis \
  -target=google_artifact_registry_repository.repo \
  -target=google_storage_bucket.raw \
  -target=google_storage_bucket.buckets \
  -target=google_service_account.sas \
  -target=google_secret_manager_secret.secrets \
  -target=google_secret_manager_secret_version.secret_versions \
  -target=google_bigquery_dataset.datasets \
  -target=google_data_catalog_taxonomy.pii_taxonomy \
  -target=google_data_catalog_policy_tag.restricted_pii
cd ..

echo "=== [3/6] Building all 5 microservice & job containers via Cloud Build ==="
for svc in orders-api file-generator orders-extractor status-api pii-lookup; do
  echo "Building ${svc}..."
  gcloud builds submit --quiet --tag "${REPO}/${svc}:latest" "services/${svc}"
done

echo "=== [4/6] Uploading Spark job, YAML contracts, DAGs, and SQL artifacts to GCS ==="
gcloud storage cp spark/etl_job.py "gs://${PROJECT_ID}-artifacts/spark/etl_job.py"
gcloud storage cp contracts/*.yaml "gs://${PROJECT_ID}-artifacts/contracts/"
gcloud storage rsync -r dags "gs://${PROJECT_ID}-artifacts/dags"
gcloud storage rsync -r sql "gs://${PROJECT_ID}-artifacts/sql"

echo "=== [5/6] Applying full Terraform stack (Cloud Run, Scheduler, Airflow VM, Monitoring) ==="
cd infra
terraform apply -auto-approve
cd ..

echo "=== [6/6] Initializing BigQuery ops_audit & curated tables ==="
bq query --use_legacy_sql=false < sql/ddl/01_ops_and_vault.sql
bq query --use_legacy_sql=false < sql/ddl/02_curated_tables.sql

echo "Deployment complete!"