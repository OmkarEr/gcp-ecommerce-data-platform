resource "google_cloud_run_v2_job" "file_generator" {
  name                = "file-generator"
  location            = var.region
  deletion_protection = false
  labels              = local.common_labels

  template {
    template {
      service_account = google_service_account.sas["file_generator"].email
      timeout         = "600s"
      max_retries     = 1

      containers {
        image = "${var.region}-docker.pkg.dev/${var.project_id}/ecom-platform/file-generator:latest"

        resources {
          limits = {
            cpu    = "1"
            memory = "1Gi"
          }
        }

        env {
          name  = "RAW_BUCKET"
          value = google_storage_bucket.raw.name
        }
        env {
          name  = "ORDERS_API_URL"
          value = google_cloud_run_v2_service.orders_api.uri
        }
        env {
          name = "ORDERS_API_TOKEN"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.secrets["orders-api-token"].secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.access]
}

resource "google_secret_manager_secret_iam_member" "file_gen_api_secret" {
  secret_id = google_secret_manager_secret.secrets["orders-api-token"].id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.sas["file_generator"].email}"
}

resource "google_cloud_run_v2_service_iam_member" "file_gen_call_orders_api" {
  location = google_cloud_run_v2_service.orders_api.location
  name     = google_cloud_run_v2_service.orders_api.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.sas["file_generator"].email}"
}

# Cloud Scheduler triggers daily file drop at 01:30 UTC (before 02:00 UTC due time)
resource "google_project_iam_member" "scheduler_run_invoker" {
  project = var.project_id
  role    = "roles/run.invoker"
  member  = "serviceAccount:${google_service_account.sas["airflow"].email}"
}

resource "google_cloud_scheduler_job" "daily_file_drop" {
  name      = "daily-file-generator-trigger"
  region    = var.region
  schedule  = "30 1 * * *"
  time_zone = "UTC"

  http_target {
    http_method = "POST"
    uri         = "https://${var.region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.file_generator.name}:run"

    oauth_token {
      service_account_email = google_service_account.sas["airflow"].email
    }
  }

  depends_on = [google_project_service.apis]
}