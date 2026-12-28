resource "google_cloud_run_v2_job" "orders_extractor" {
  name                = "orders-extractor"
  location            = var.region
  deletion_protection = false
  labels              = local.common_labels

  template {
    template {
      service_account = google_service_account.sas["orders_extractor"].email
      timeout         = "900s"
      max_retries     = 0

      containers {
        image = "${var.region}-docker.pkg.dev/${var.project_id}/ecom-platform/orders-extractor:latest"

        resources {
          limits = {
            cpu    = "1"
            memory = "512Mi"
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
          name  = "MAX_RPS"
          value = "4.0"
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