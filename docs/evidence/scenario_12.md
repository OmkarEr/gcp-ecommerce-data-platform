# Scenario 12: GDPR/Privacy deletion request for CUST-000010 across all layers with evidence

**Status:** `PASSED`  
**Captured At (UTC):** `2026-12-29T11:05:51.036274+00:00`

## Evidence & Execution Output

```text
Deletion evidence ledger record:
{
  "request_id": "del-367e6954f43b",
  "customer_id": "CUST-000010",
  "original_token": "TOK-89b5c8fbeb4c9befcef42d3d0a817195",
  "replacement_unlinked_token": "DELETED-1a3e84c851197fd62d532ae3",
  "layers_processed": {
    "raw_gcs_scrubbed_files": 3,
    "quarantine_gcs_deleted_objects": 0,
    "processed_gcs_deleted_parquets": 0,
    "pii_vault": "PII nullified and is_deleted=TRUE",
    "curated_and_marts": "Token unlinked and removed from vw_marketing_audience"
  },
  "residual_retention_note": "BigQuery Time Travel retains prior table snapshots for 7 days (fail-safe +7 days); GCS raw bucket lifecycle purges archived object versions within 3 days."
}

Post-deletion pii-lookup check HTTP status: 404 ({"detail":"Customer 'CUST-000010' record has been purged per privacy request"})
```
