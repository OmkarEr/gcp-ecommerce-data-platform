# Operational Runbook - E-Commerce Data Platform

**GCP Project:** `ecom-de-l3-2612281039` | **Region:** `us-central1`

---

## 1. Daily SLA & Partition Readiness Lifecycle

* **06:00 UTC Cut-Off (`PROVISIONAL`):** If upstream feeds (such as `order_items`) arrive after 06:00 UTC, Airflow publishes available data and records `status = PROVISIONAL` in `ops_audit.partition_status` (exposed via `status-api`).
* **Late-Arrival & Correction Reconciliation (`FINAL`):** When delayed files or historical corrections (`D-4` to `D-21`) land, `daily_ecommerce_etl` executes the 21-day lookback Dataproc Serverless Spark job, runs `sql/marts/01_curated_merge.sql`, validates BigQuery DQ gates, rebuilds marts (`sql/marts/02_build_marts.sql`), and promotes the partition to `FINAL`.

---

## 2. Deployment, Replay & Teardown Procedures

* **Full Provisioning (< 20 min):** `./scripts/deploy.sh`
* **Historical Backfill / Replay:** `./scripts/replay.sh <RUN_DATE> <LOOKBACK_DAYS>` (e.g., `./scripts/replay.sh 2026-12-27 7`)
* **Full Resource Teardown:** `./scripts/teardown.sh`

---

## 3. Incident Response Playbooks

### Playbook A: Upstream `orders-api` Rate Limiting (`429`) or `5xx` Outage
1. **Automated Behavior:** `orders-extractor` honors `Retry-After` headers with bounded exponential backoff + jitter and persists per-page checkpoints under `gs://ecom-de-l3-2612281039-raw/checkpoints/`.
2. **Operator Action:** Re-trigger the failed Airflow task; extraction resumes cleanly from the last committed page without duplicating published partitions.

### Playbook B: Quarantine Threshold Breach (`alert_quarantine_spike`)
1. **Symptom:** Dataproc Serverless batch exits with code `1` because malformed rows exceeded `1.0%`. Curated tables remain unmodified.
2. **Triage:** Inspect rejected payloads and validation error reasons in `gs://ecom-de-l3-2612281039-quarantine/<dataset>/dt=<YYYY-MM-DD>/`.
3. **Resolution:** Coordinate upstream fix, then run `./scripts/replay.sh <RUN_DATE> <LOOKBACK_DAYS>`.

### Playbook C: Breaking Schema Contract Violation
1. **Symptom:** Spark driver fails fast when a required column defined in `contracts/<dataset>.yaml` is missing or renamed (e.g., `unit_price -> price`).
2. **Resolution:** Reject the malformed upstream drop, or update `contracts/<dataset>.yaml` and sync `gs://ecom-de-l3-2612281039-artifacts/contracts/`.

### Playbook D: Stuck Concurrent Run Lease
1. **Symptom:** A run exits with `PreconditionFailed` on `gs://ecom-de-l3-2612281039-raw/coordination/lease_<date>.lock`.
2. **Resolution:** Confirm no active Dataproc batch is running for `<date>`, delete the stale `.lock` object in GCS, and clear the Airflow task state.

### Playbook E: GDPR / Privacy Right-to-Erasure Request
1. **Execution:** Trigger `privacy_deletion_dag` in Airflow with config `{"customer_id": "<CUST-ID>"}`.
2. **Verification:** Confirm `404 Not Found` from `pii-lookup` and verify the signed erasure record in `ops_audit.deletion_ledger`.