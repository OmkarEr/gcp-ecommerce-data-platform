locals {
  service_accounts = {
    orders_api       = "Orders REST API"
    file_generator   = "File drop generator"
    orders_extractor = "API extractor job"
    status_api       = "Dataset status API"
    pii_lookup       = "Audited PII lookup"
    spark_processor  = "Dataproc Spark job"
    airflow          = "Airflow orchestrator"
    persona_analyst  = "Analyst persona"
    persona_support  = "Support persona"
  }
}

resource "google_service_account" "sas" {
  for_each     = local.service_accounts
  account_id   = "sa-${replace(each.key, "_", "-")}"
  display_name = each.value
  depends_on   = [google_project_service.apis]
}

resource "random_password" "secrets" {
  for_each = {
    orders_api_token = 32
    pii_hmac_key     = 64
  }
  length  = each.value
  special = false
}

resource "google_secret_manager_secret" "secrets" {
  for_each = {
    orders-api-token = "orders_api_token"
    pii-hmac-key     = "pii_hmac_key"
  }
  secret_id = each.key
  labels    = local.common_labels

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "secret_versions" {
  for_each    = google_secret_manager_secret.secrets
  secret      = each.value.id
  secret_data = random_password.secrets[replace(each.key, "-", "_")].result
}

locals {
  secret_access = {
    api_srv = { secret = "orders-api-token", sa = "orders_api" }
    ext_job = { secret = "orders-api-token", sa = "orders_extractor" }
    spk_job = { secret = "pii-hmac-key", sa = "spark_processor" }
  }
}

resource "google_secret_manager_secret_iam_member" "access" {
  for_each  = local.secret_access
  secret_id = google_secret_manager_secret.secrets[each.value.secret].id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.sas[each.value.sa].email}"
}