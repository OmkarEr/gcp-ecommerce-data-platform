resource "google_cloud_run_v2_service" "orders_api" {
  name                = "orders-api"
  location            = var.region
  deletion_protection = false
  labels              = local.common_labels

  template {
    service_account = google_service_account.sas["orders_api"].email
    timeout         = "60s"

    scaling {
      min_instance_count = 1
      max_instance_count = 1
    }

    containers {
      image = "${var.region}-docker.pkg.dev/${var.project_id}/ecom-platform/orders-api:latest"

      resources {
        limits = {
          cpu    = "1"
          memory = "1Gi"
        }
      }

      env {
        name  = "INITIAL_ORDER_COUNT"
        value = "1000000"
      }
      env {
        name  = "CHAOS_ENABLED"
        value = "true"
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

      startup_probe {
        http_get {
          path = "/healthz"
        }
        initial_delay_seconds = 5
        period_seconds        = 5
        failure_threshold     = 12
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.access]
}

# Allow authenticated invocations from orders-extractor and airflow (API itself enforces Bearer token)
resource "google_cloud_run_v2_service_iam_member" "orders_api_invokers" {
  for_each = toset(["orders_extractor", "airflow"])
  location = google_cloud_run_v2_service.orders_api.location
  name     = google_cloud_run_v2_service.orders_api.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.sas[each.key].email}"
}

output "orders_api_url" {
  value = google_cloud_run_v2_service.orders_api.uri
}