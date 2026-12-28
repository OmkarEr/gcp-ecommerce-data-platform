CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.ops_audit.pipeline_runs` (
  run_id STRING NOT NULL OPTIONS(description="Unique pipeline execution identifier"),
  dag_id STRING NOT NULL OPTIONS(description="Orchestrator DAG identifier"),
  logical_date TIMESTAMP NOT NULL OPTIONS(description="Airflow logical execution timestamp"),
  started_at TIMESTAMP NOT NULL OPTIONS(description="Run start UTC timestamp"),
  ended_at TIMESTAMP OPTIONS(description="Run completion UTC timestamp"),
  status STRING NOT NULL OPTIONS(description="RUNNING, SUCCESS, FAILED"),
  rows_processed INT64 OPTIONS(description="Total valid rows processed"),
  rows_quarantined INT64 OPTIONS(description="Total bad rows routed to quarantine"),
  details_json STRING OPTIONS(description="Structured run metadata payload")
)
PARTITION BY DATE(started_at)
CLUSTER BY dag_id, status
OPTIONS(
  description="Execution history and lineage tracking for all pipeline runs",
  labels=[("owner", "data-engineering"), ("classification", "internal")]
);

CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.ops_audit.partition_status` (
  dataset_name STRING NOT NULL OPTIONS(description="Target dataset or mart name"),
  partition_date DATE NOT NULL OPTIONS(description="Business date partition"),
  status STRING NOT NULL OPTIONS(description="PROVISIONAL or FINAL"),
  last_refresh_time TIMESTAMP NOT NULL OPTIONS(description="Timestamp when partition was last built"),
  row_counts_json STRING OPTIONS(description="JSON map of table row counts"),
  data_quality_result STRING NOT NULL OPTIONS(description="PASSED or FAILED"),
  pipeline_run_id STRING NOT NULL OPTIONS(description="Run ID that produced this partition state"),
  notes STRING OPTIONS(description="SLA or late-arrival context")
)
PARTITION BY partition_date
CLUSTER BY dataset_name, status
OPTIONS(
  description="Authoritative partition readiness and SLA state backing status-api",
  labels=[("owner", "data-engineering"), ("classification", "internal")]
);

CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.ops_audit.dq_results` (
  check_id STRING NOT NULL OPTIONS(description="Unique DQ check execution ID"),
  run_id STRING NOT NULL OPTIONS(description="Pipeline run ID"),
  partition_date DATE NOT NULL OPTIONS(description="Evaluated partition date"),
  table_name STRING NOT NULL OPTIONS(description="Evaluated BigQuery table"),
  rule_name STRING NOT NULL OPTIONS(description="DQ rule identifier"),
  severity STRING NOT NULL OPTIONS(description="BLOCKER or WARN"),
  passed BOOL NOT NULL OPTIONS(description="True when rule passed"),
  metric_value FLOAT64 OPTIONS(description="Observed metric value"),
  threshold_value FLOAT64 OPTIONS(description="Configured threshold"),
  checked_at TIMESTAMP NOT NULL OPTIONS(description="Check evaluation timestamp")
)
PARTITION BY partition_date
CLUSTER BY table_name, passed
OPTIONS(
  description="Data quality gate audit log",
  labels=[("owner", "data-engineering"), ("classification", "internal")]
);

CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.ops_audit.pii_access_audit` (
  audit_id STRING NOT NULL OPTIONS(description="Unique audit record ID"),
  accessed_at TIMESTAMP NOT NULL OPTIONS(description="UTC timestamp of lookup"),
  caller_identity STRING NOT NULL OPTIONS(description="IAM authenticated caller email/sub"),
  customer_id STRING NOT NULL OPTIONS(description="Queried customer ID"),
  reason STRING NOT NULL OPTIONS(description="Support ticket or reason"),
  outcome STRING NOT NULL OPTIONS(description="SUCCESS, NOT_FOUND, or REDACTED_DELETED"),
  correlation_id STRING NOT NULL OPTIONS(description="Request correlation ID")
)
PARTITION BY DATE(accessed_at)
CLUSTER BY caller_identity, customer_id
OPTIONS(
  description="Immutable audit log of every pii-lookup service invocation",
  labels=[("owner", "security-governance"), ("classification", "confidential")]
);

CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.ops_audit.deletion_requests` (
  request_id STRING NOT NULL OPTIONS(description="Privacy deletion request ID"),
  customer_id STRING NOT NULL OPTIONS(description="Raw customer ID requested for erasure"),
  customer_token STRING NOT NULL OPTIONS(description="HMAC customer token"),
  requested_at TIMESTAMP NOT NULL OPTIONS(description="Request timestamp"),
  completed_at TIMESTAMP NOT NULL OPTIONS(description="Completion timestamp"),
  evidence_json STRING NOT NULL OPTIONS(description="Per-layer deletion verification summary")
)
OPTIONS(
  description="GDPR/privacy deletion fulfillment ledger and evidence records",
  labels=[("owner", "security-governance"), ("classification", "confidential")]
);