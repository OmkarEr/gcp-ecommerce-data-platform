# Operational Runbook - E-Commerce Data Platform (`ecom-de-l3-2612281039`)

## 1. Daily SLA & Partition Lifecycle
- **06:00 UTC Cut-Off:** Delayed upstream feeds mark partitions `PROVISIONAL` in `ops_audit.partition_status` (`status-api`).
- **Late Reconciliation:** Late files and `D-4..D-21` corrections re-run the 21d Spark + BQ MERGE pipeline, DQ gates, and mart rebuild to promote to `FINAL`.

## 2. Incident Playbooks
- **API 429/5xx:** Re-trigger task; `orders-extractor` resumes from GCS page checkpoints.
- **Quarantine >1%:** Inspect `gs://ecom-de-l3-2612281039-quarantine/`, fix feed, run `./scripts/replay.sh`.
- **Schema Drift:** Update `contracts/*.yaml` and sync `gs://ecom-de-l3-2612281039-artifacts/contracts/`.
- **Stuck Lease:** Delete `gs://ecom-de-l3-2612281039-raw/coordination/lease_<date>.lock` and clear task.
- **GDPR Erasure:** Trigger `privacy_deletion_dag` with `{"customer_id": "<ID>"}`; verify `404` on `pii-lookup`.
