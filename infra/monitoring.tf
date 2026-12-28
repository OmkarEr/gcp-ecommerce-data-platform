resource "google_monitoring_notification_channel" "email_alerts" {
  display_name = "Data Engineering On-Call Email"
  type         = "email"

  labels = {
    email_address = var.alert_email
  }

  depends_on = [google_project_service.apis]
}

# Log-based metrics for quarantined rows, DQ/contract failures, and API 429/5xx rates
resource "google_logging_metric" "quarantined_rows" {
  name        = "ecom_quarantined_rows"
  description = "Count of Spark ETL quarantine gate evaluations with bad rows"
  filter      = "jsonPayload.service=\"spark-etl\" AND jsonPayload.message=\"Evaluated quarantine gate\" AND jsonPayload.quarantined_rows>0"

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }

  depends_on = [google_project_service.apis]
}

resource "google_logging_metric" "pipeline_failures" {
  name        = "ecom_pipeline_failures"
  description = "Count of Airflow task failures, schema violations, and DQ gate blocks"
  filter      = "severity>=ERROR AND (jsonPayload.service=\"spark-etl\" OR textPayload:\"PIPELINE_FAILURE_ALERT\" OR textPayload:\"QUARANTINE THRESHOLD EXCEEDED\" OR textPayload:\"SCHEMA CONTRACT VIOLATION\")"

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }

  depends_on = [google_project_service.apis]
}

resource "google_logging_metric" "api_429_5xx" {
  name        = "ecom_orders_api_errors"
  description = "Count of 429 and 5xx responses from orders-api"
  filter      = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"orders-api\" AND (httpRequest.status>=429 OR jsonPayload.message=~\"Injecting (429|5xx) chaos\")"

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }

  depends_on = [google_project_service.apis]
}

# Alert Policy 1: Pipeline / DAG / Schema / DQ Run Failure
resource "google_monitoring_alert_policy" "alert_pipeline_failure" {
  display_name = "Ecom Platform - Pipeline Run or Contract Failure"
  combiner     = "OR"

  conditions {
    display_name = "Pipeline error or contract/DQ violation detected"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.pipeline_failures.name}\" AND resource.type=\"global\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }

  notification_channels = [google_monitoring_notification_channel.email_alerts.name]
  alert_strategy {
    auto_close = "1800s"
  }
}

# Alert Policy 2: Quarantine Spike (> 50 bad rows in 5 minutes)
resource "google_monitoring_alert_policy" "alert_quarantine_spike" {
  display_name = "Ecom Platform - Quarantine Row Spike"
  combiner     = "OR"

  conditions {
    display_name = "Quarantined rows exceeded threshold"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.quarantined_rows.name}\" AND resource.type=\"global\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 50

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }

  notification_channels = [google_monitoring_notification_channel.email_alerts.name]
  alert_strategy {
    auto_close = "1800s"
  }
}

# Alert Policy 3: Freshness SLO Breach (No successful orders-extractor completion in 90 minutes)
resource "google_monitoring_alert_policy" "alert_freshness_slo" {
  display_name = "Ecom Platform - Orders Freshness SLO Breach (>90m)"
  combiner     = "OR"

  conditions {
    display_name = "No orders-extractor Cloud Run execution completed within 90 minutes"
    condition_absent {
      filter   = "metric.type=\"run.googleapis.com/job/completed_execution_count\" AND resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"orders-extractor\""
      duration = "5400s"

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }

  notification_channels = [google_monitoring_notification_channel.email_alerts.name]
  alert_strategy {
    auto_close = "3600s"
  }
}

# Cloud Monitoring Dashboard: Runs, Freshness, Rows Processed, Quarantined Rows, API Error & 429 Rates
resource "google_monitoring_dashboard" "platform_dashboard" {
  dashboard_json = jsonencode({
    displayName = "E-Commerce Data Platform Observability"
    gridLayout = {
      columns = "2"
      widgets = [
        {
          title = "Cloud Run Job Executions (Extractor & File Generator)"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"run.googleapis.com/job/completed_execution_count\" AND resource.type=\"cloud_run_job\""
                  aggregation = {
                    alignmentPeriod  = "300s"
                    perSeriesAligner = "ALIGN_SUM"
                  }
                }
              }
              plotType = "STACKED_BAR"
            }]
          }
        },
        {
          title = "Orders API 429 & 5xx Error Rate"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.api_429_5xx.name}\" AND resource.type=\"global\""
                  aggregation = {
                    alignmentPeriod  = "60s"
                    perSeriesAligner = "ALIGN_RATE"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "Quarantined Rows Over Time"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.quarantined_rows.name}\" AND resource.type=\"global\""
                  aggregation = {
                    alignmentPeriod  = "300s"
                    perSeriesAligner = "ALIGN_SUM"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "Pipeline Failures & Contract Violations"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.pipeline_failures.name}\" AND resource.type=\"global\""
                  aggregation = {
                    alignmentPeriod  = "300s"
                    perSeriesAligner = "ALIGN_SUM"
                  }
                }
              }
              plotType = "STACKED_BAR"
            }]
          }
        },
        {
          title = "Dataproc Serverless Batch Executor Count (Rows Processing Compute)"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"dataproc.googleapis.com/batch/executor/active_count\" AND resource.type=\"cloud_dataproc_batch\""
                  aggregation = {
                    alignmentPeriod  = "60s"
                    perSeriesAligner = "ALIGN_MEAN"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "BigQuery Stored Bytes Across Datasets (Freshness & Growth)"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"bigquery.googleapis.com/storage/stored_bytes\" AND resource.type=\"bigquery_dataset\""
                  aggregation = {
                    alignmentPeriod  = "3600s"
                    perSeriesAligner = "ALIGN_MEAN"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        }
      ]
    }
  })
}