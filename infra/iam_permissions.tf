locals {
  bucket_iam = [
    { b = google_storage_bucket.raw.name, r = "roles/storage.objectAdmin", sa = "file_generator" },
    { b = google_storage_bucket.raw.name, r = "roles/storage.objectAdmin", sa = "orders_extractor" },
    { b = google_storage_bucket.raw.name, r = "roles/storage.objectViewer", sa = "spark_processor" },
    { b = google_storage_bucket.buckets["artifacts"].name, r = "roles/storage.objectViewer", sa = "spark_processor" },
    { b = google_storage_bucket.buckets["processed"].name, r = "roles/storage.objectAdmin", sa = "spark_processor" },
    { b = google_storage_bucket.buckets["quarantine"].name, r = "roles/storage.objectAdmin", sa = "spark_processor" }
  ]
}
resource "google_storage_bucket_iam_member" "bucket_roles" {
  for_each = { for idx, v in local.bucket_iam : "${v.sa}_${idx}" => v }
  bucket   = each.value.b
  role     = each.value.r
  member   = "serviceAccount:${google_service_account.sas[each.value.sa].email}"
}

resource "google_storage_bucket_iam_member" "airflow_buckets" {
  for_each = toset(concat([google_storage_bucket.raw.name], [for b in google_storage_bucket.buckets : b.name]))
  bucket   = each.key
  role     = "roles/storage.objectAdmin"
  member   = "serviceAccount:${google_service_account.sas["airflow"].email}"
}
resource "google_project_iam_member" "spark_worker" {
  project = var.project_id
  role    = "roles/dataproc.worker"
  member  = "serviceAccount:${google_service_account.sas["spark_processor"].email}"
}

resource "google_project_iam_member" "airflow_dataproc" {
  project = var.project_id
  role    = "roles/dataproc.editor"
  member  = "serviceAccount:${google_service_account.sas["airflow"].email}"
}

resource "google_service_account_iam_member" "airflow_act_as_spark" {
  service_account_id = google_service_account.sas["spark_processor"].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.sas["airflow"].email}"
}
resource "google_project_iam_member" "bq_job_users" {
  for_each = toset(["spark_processor", "status_api", "pii_lookup", "airflow", "persona_analyst"])
  project  = var.project_id
  role     = "roles/bigquery.jobUser"
  member   = "serviceAccount:${google_service_account.sas[each.key].email}"
}

resource "google_project_iam_audit_config" "bq_audit" {
  project = var.project_id
  service = "bigquery.googleapis.com"
  audit_log_config { log_type = "ADMIN_READ" }
  audit_log_config { log_type = "DATA_READ" }
  audit_log_config { log_type = "DATA_WRITE" }
}
