locals {
  bq_datasets = {
    staging   = "Transient staging tables"
    curated   = "SCD2 dimensions and reconciled facts"
    marts     = "Analytics marts and views"
    pii_vault = "Restricted PII vault"
    ops_audit = "Pipeline metadata, DQ gates, PII audits"
  }
}
resource "google_bigquery_dataset" "datasets" {
  for_each                   = local.bq_datasets
  dataset_id                 = each.key
  friendly_name              = each.key
  description                = each.value
  location                   = var.bq_location
  delete_contents_on_destroy = true
  labels                     = local.common_labels
  depends_on                 = [google_project_service.apis]
}
locals {
  ds_iam = [
    { d = "staging", r = "roles/bigquery.dataEditor", sa = "spark_processor" },
    { d = "pii_vault", r = "roles/bigquery.dataEditor", sa = "spark_processor" },
    { d = "ops_audit", r = "roles/bigquery.dataEditor", sa = "spark_processor" },
    { d = "ops_audit", r = "roles/bigquery.dataViewer", sa = "status_api" },
    { d = "pii_vault", r = "roles/bigquery.dataViewer", sa = "pii_lookup" },
    { d = "ops_audit", r = "roles/bigquery.dataEditor", sa = "pii_lookup" },
    { d = "marts", r = "roles/bigquery.dataViewer", sa = "persona_analyst" }
  ]
}
resource "google_bigquery_dataset_iam_member" "ds_roles" {
  for_each   = { for idx, v in local.ds_iam : "${v.sa}_${v.d}" => v }
  dataset_id = google_bigquery_dataset.datasets[each.value.d].dataset_id
  role       = each.value.r
  member     = "serviceAccount:${google_service_account.sas[each.value.sa].email}"
}

resource "google_bigquery_dataset_iam_member" "airflow_all_ds" {
  for_each   = google_bigquery_dataset.datasets
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sas["airflow"].email}"
}
resource "google_data_catalog_taxonomy" "pii_taxonomy" {
  region                 = lower(var.bq_location)
  display_name           = "ecom_pii_governance"
  description            = "Column-level access control taxonomy for customer PII"
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]
  depends_on             = [google_project_service.apis]
}

resource "google_data_catalog_policy_tag" "restricted_pii" {
  taxonomy     = google_data_catalog_taxonomy.pii_taxonomy.id
  display_name = "restricted_pii"
  description  = "Direct customer identifiers (name, email, phone, address)"
}
resource "google_data_catalog_policy_tag_iam_member" "pii_readers" {
  for_each   = toset(["pii_lookup", "airflow"])
  policy_tag = google_data_catalog_policy_tag.restricted_pii.name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = "serviceAccount:${google_service_account.sas[each.key].email}"
}

output "pii_policy_tag_id" {
  value = google_data_catalog_policy_tag.restricted_pii.name
}

output "artifact_registry_repo" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.repo.repository_id}"
}

resource "google_bigquery_table" "customer_pii" {
  dataset_id          = google_bigquery_dataset.datasets["pii_vault"].dataset_id
  table_id            = "customer_pii"
  deletion_protection = false
  description         = "Restricted PII vault storing raw contact details linked via customer_token"
  labels              = merge(local.common_labels, { classification = "restricted_pii" })
  clustering          = ["customer_id"]

  schema = jsonencode([
    {
      name        = "customer_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Raw customer identifier"
    },
    {
      name        = "customer_token"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "HMAC-SHA256 keyed customer token"
    },
    {
      name        = "name"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Customer full name"
      policyTags  = { names = [google_data_catalog_policy_tag.restricted_pii.name] }
    },
    {
      name        = "email"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Customer email address"
      policyTags  = { names = [google_data_catalog_policy_tag.restricted_pii.name] }
    },
    {
      name        = "phone"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Customer phone number"
      policyTags  = { names = [google_data_catalog_policy_tag.restricted_pii.name] }
    },
    {
      name        = "address"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Customer physical address"
      policyTags  = { names = [google_data_catalog_policy_tag.restricted_pii.name] }
    },
    {
      name        = "is_deleted"
      type        = "BOOLEAN"
      mode        = "REQUIRED"
      description = "True when customer is purged under privacy request"
    },
    {
      name        = "updated_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "Last update timestamp"
    },
    {
      name        = "run_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Pipeline run ID"
    }
  ])
}