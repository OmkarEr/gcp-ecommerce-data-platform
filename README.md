# Cloud-Native E-Commerce Data Platform on GCP

Production data engineering platform on GCP (`ecom-de-l3-2612281039`) with resilient API ingestion, contract-enforced PySpark ETL, SCD Type 2 modeling, BigQuery marts, column-level PII governance, GDPR erasure, and Cloud Monitoring.

## Architecture
- **Ingestion:** Cloud Run `orders-api`, `file-generator` job, checkpointed `orders-extractor` (4.5 RPS GCS limiter, atomic `_SUCCESS` markers).
- **Processing:** Dataproc Serverless (`spark/etl_job.py`) enforcing YAML contracts, quarantine gates (`<=1%` quarantined, `>1%` blocked), and HMAC-SHA256 PII tokenization.
- **Warehouse:** BigQuery `staging`, `curated` (SCD2 `dim_customer`, inferred members, 21d `MERGE`), and 8 `marts.*` tables.
- **Governance:** `pii_vault.customer_pii` with Data Catalog policy tags, audited `pii-lookup` API, and cross-layer `privacy_deletion_dag`.

## Quickstart
- Deploy: `./scripts/deploy.sh` | Replay: `./scripts/replay.sh 2026-12-20 2026-12-27` | Teardown: `./scripts/teardown.sh`

## Verification Evidence (12/12 Passed)
See `docs/evidence/scenario_01.md` through `docs/evidence/scenario_12.md` for live verification outputs across crash recovery, 429/5xx chaos, 14d backfill, late refunds, late/corrected files, inferred dimensions, SCD2 PIT revenue, quarantine gates, schema drift, GCS leases, PII RBAC/audit, and GDPR erasure.
