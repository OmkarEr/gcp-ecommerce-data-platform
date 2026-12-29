# Cloud-Native E-Commerce Data Platform on GCP

An end-to-end data engineering platform on Google Cloud Platform (`ecom-de-l3-2612281039`) featuring resilient API ingestion, contract-enforced PySpark processing, SCD Type 2 dimensional modeling, BigQuery analytical marts, column-level PII governance, automated GDPR right-to-erasure, and Cloud Monitoring observability.

---

## 1. Architecture Diagram

```text
+-------------------+     +-----------------------+     +----------------------------+
|  Orders REST API  |     |  Batch File Generator |     |  YAML Data Contracts       |
|  (Cloud Run Svc)  |     |  (Cloud Run Job)      |     |  (contracts/*.yaml)        |
+---------+---------+     +-----------+-----------+     +-------------+--------------+
          |                           |                               |
          v                           v                               v
+-------------------+     +----------------------------------------------------------+
| Orders Extractor  |---->| GCS Raw Landing (gs://ecom-de-l3-2612281039-raw)         |
| (Page Checkpoint  |     | Atomic _SUCCESS markers + Distributed GCS Rate Limiter   |
|  + Chaos Backoff) |     | (4.5 RPS token bucket) + Object Lease Mutual Exclusion  |
+-------------------+     +---------------------------+------------------------------+
                                                      |
                                                      v
                                    +------------------------------------+
                                    | Dataproc Serverless (PySpark ETL)  |
                                    | - Schema & Row DQ Contract Gates   |
                                    | - Quarantine (<=1% pass, >1% fail) |
                                    | - Salted HMAC-SHA256 Tokenization  |
                                    +-----------------+------------------+
                                                      |
                        +-----------------------------+-----------------------------+
                        v                                                           v
+-----------------------------------------------+   +-----------------------------------------------+
| BigQuery Curated & Marts                      |   | BigQuery PII Vault & Audit                    |
| - staging.* -> curated.* (SCD2 + Inferred)    |   | - pii_vault.customer_pii (Data Catalog Tags)  |
| - 21-Day Out-of-Order Incremental MERGE       |   | - ops_audit.pii_access_audit & erasure_ledger |
| - marts.* (8 Executive & Operational Marts)   |   | - ops_audit.partition_status                  |
+-----------------------+-----------------------+   +-----------------------+-----------------------+
                        |                                                   |
                        v                                                   v
+-----------------------------------------------+   +-----------------------------------------------+
| Partition Readiness Status API (Cloud Run)    |   | Audited PII Lookup Service (Cloud Run)        |
| PROVISIONAL (06:00 UTC) -> FINAL              |   | Role-gated support lookup + reason logging    |
+-----------------------------------------------+   +-----------------------------------------------+