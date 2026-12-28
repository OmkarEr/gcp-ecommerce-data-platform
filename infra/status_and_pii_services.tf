resource "google_cloud_run_v2_service" "status_api" {
  name                = "status-api"
  location            = var.region
  deletion_protection = false
  labels              = local.common_labels

  template {
    service_account = google_service_account.sas["status_api"].email
    timeout         = "30s"

    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }

    containers {
      image = "${var.region}-docker.pkg.dev/${var.project_id}/ecom-platform/status-api:latest"

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }

      env {
        name  = "PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "OPS_DATASET"
        value = "ops_audit"
      }
    }
  }
}

# Analysts, support, and airflow can query dataset freshness/status
resource "google_cloud_run_v2_service_iam_member" "status_api_invokers" {
  for_each = toset(["persona_analyst", "persona_support", "airflow"])
  location = google_cloud_run_v2_service.status_api.location
  name     = google_cloud_run_v2_service.status_api.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.sas[each.key].email}"
}

resource "google_cloud_run_v2_service" "pii_lookup" {
  name                = "pii-lookup"
  location            = var.region
  deletion_protection = false
  labels              = merge(local.common_labels, { classification = "restricted-pii" })

  template {
    service_account = google_service_account.sas["pii_lookup"].email
    timeout         = "30s"

    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }

    containers {
      image = "${var.region}-docker.pkg.dev/${var.project_id}/ecom-platform/pii-lookup:latest"

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }

      env {
        name  = "PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "VAULT_DATASET"
        value = "pii_vault"
      }
      env {
        name  = "OPS_DATASET"
        value = "ops_audit"
      }
    }
  }
}

# STRICT IAM: ONLY the support persona may invoke pii-lookup (analysts & pipeline SAs cannot)
resource "google_cloud_run_v2_service_iam_member" "pii_lookup_support_only" {
  location = google_cloud_run_v2_service.pii_lookup.location
  name     = google_cloud_run_v2_service.pii_lookup.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.sas["persona_support"].email}"
}

# Allow project engineer to impersonate analyst & support personas via short-lived OIDC tokens (zero SA keys)
resource "google_service_account_iam_member" "impersonate_personas" {
  for_each           = toset(["persona_analyst", "persona_support", "airflow"])
  service_account_id = google_service_account.sas[each.key].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:${var.admin_user_email}"
}

output "status_api_url" {
  value = google_cloud_run_v2_service.status_api.uri
}

output "pii_lookup_url" {
  value = google_cloud_run_v2_service.pii_lookup.uri
}