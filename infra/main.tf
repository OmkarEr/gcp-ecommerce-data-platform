locals {
  required_apis = [
    "cloudresourcemanager.googleapis.com", "serviceusage.googleapis.com",
    "iam.googleapis.com", "storage.googleapis.com", "cloudbuild.googleapis.com",
    "artifactregistry.googleapis.com", "secretmanager.googleapis.com",
    "compute.googleapis.com", "run.googleapis.com", "bigquery.googleapis.com",
    "dataproc.googleapis.com", "cloudscheduler.googleapis.com",
    "monitoring.googleapis.com", "logging.googleapis.com",
    "datacatalog.googleapis.com", "bigquerydatapolicy.googleapis.com"
  ]
  common_labels = {
    project = "ecom-data-platform", managed_by = "terraform",
    owner = "data-engineering", environment = "prod"
  }
}
resource "google_project_service" "apis" {
  for_each           = toset(local.required_apis)
  project            = var.project_id
  service            = each.key
  disable_on_destroy = false
}

resource "google_artifact_registry_repository" "repo" {
  location      = var.region
  repository_id = "ecom-platform"
  description   = "Container images for microservices and Airflow"
  format        = "DOCKER"
  labels        = local.common_labels
  depends_on    = [google_project_service.apis]
}
resource "google_storage_bucket" "raw" {
  name                        = "${var.project_id}-raw"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
  labels                      = merge(local.common_labels, { classification = "restricted-pii" })
  versioning { enabled = true }
  lifecycle_rule {
    condition { age = 3 }
    action { type = "Delete" }
  }
  depends_on = [google_project_service.apis]
}
resource "google_storage_bucket" "buckets" {
  for_each                    = toset(["processed", "quarantine", "artifacts"])
  name                        = "${var.project_id}-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
  labels                      = local.common_labels
  depends_on                  = [google_project_service.apis]
}
