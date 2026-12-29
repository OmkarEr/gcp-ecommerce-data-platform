from fpdf import FPDF


def generate() -> None:
    pdf = FPDF()
    pdf.set_auto_page_break(auto=True, margin=15)

    def add_h1(title: str) -> None:
        pdf.set_font("Helvetica", "B", 13)
        pdf.set_text_color(20, 55, 110)
        pdf.cell(0, 9, title, new_x="LMARGIN", new_y="NEXT")
        pdf.set_draw_color(20, 55, 110)
        pdf.line(10, pdf.get_y(), 200, pdf.get_y())
        pdf.ln(3)

    def add_p(text: str) -> None:
        pdf.set_font("Helvetica", "", 10)
        pdf.set_text_color(30, 30, 30)
        pdf.multi_cell(0, 5.2, text)
        pdf.ln(3)

    # Page 1
    pdf.add_page()
    pdf.set_font("Helvetica", "B", 17)
    pdf.set_text_color(15, 40, 85)
    pdf.cell(0, 11, "Cloud-Native E-Commerce Data Platform on GCP", new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "I", 10)
    pdf.set_text_color(90, 90, 90)
    pdf.cell(
        0,
        6,
        "Architecture, Design Trade-Offs, Governance & Verification Report | Project: ecom-de-l3-2612281039",
        new_x="LMARGIN",
        new_y="NEXT",
    )
    pdf.ln(5)

    add_h1("1. Executive Summary & System Architecture")
    add_p(
        "This document presents the architecture, modeling trade-offs, security controls, scaling roadmap, and live verification "
        "results for the cloud-native e-commerce data platform deployed on Google Cloud Platform (ecom-de-l3-2612281039). "
        "All infrastructure is codified in Terraform (infra/) and typically deployable from an empty project in under 20 minutes via ./scripts/deploy.sh:\n"
        "- Ingestion Layer: Cloud Run orders-api (with configurable chaos injection), batch file-generator job, and checkpointed orders-extractor.\n"
        "- Raw Landing & Coordination: GCS buckets with atomic _SUCCESS manifests, per-page checkpoints, distributed GCS token-bucket rate limiting (4.5 RPS), and atomic object leases.\n"
        "- Processing & Quality Layer: Dataproc Serverless (PySpark) enforcing YAML data contracts, two-tier quarantine gates (<=1% quarantined, >1% batch blocked), and salted HMAC-SHA256 PII tokenization.\n"
        "- Warehouse & Marts: BigQuery staging, curated (SCD Type 2 dimensions, inferred dimension placeholders, 21-day incremental MERGE facts), and 8 executive/operational marts.\n"
        "- Governance & Observability: Data Catalog column-level policy tags, audited pii-lookup microservice, automated cross-layer GDPR erasure DAG, and Cloud Monitoring alerts."
    )

    add_h1("2. Ingestion Resilience, Concurrency & SLA Lifecycle")
    add_p(
        "- Crash-Safe Checkpointing: orders-extractor persists page-level cursors to GCS after every page. Interrupted runs (verified by killing at page 50 of 75) resume cleanly without exposing partial partitions or _SUCCESS markers.\n"
        "- Chaos Resilience: Verified against 30% HTTP 429 and 10% HTTP 5xx error injection, honoring Retry-After headers with bounded exponential backoff and jitter.\n"
        "- Distributed Rate Limiting: Parallel backfill workers (4 concurrent threads across 14 days) coordinate via a GCS object-generation lock to enforce a global 4.5 RPS cap.\n"
        "- Same-Date Mutual Exclusion: Airflow max_active_runs=1 paired with GCS conditional object creation (if_generation_match=0) prevents concurrent runs for the same logical date from corrupting data.\n"
        "- PROVISIONAL to FINAL Lifecycle: Delayed upstream files at the 06:00 UTC cut-off publish as PROVISIONAL in status-api and promote to FINAL once late files or D-4..D-21 corrections reconcile."
    )

    # Page 2
    pdf.add_page()
    add_h1("3. Dimensional Modeling, Late Data & Data Quality")
    add_p(
        "- SCD Type 2 & Point-in-Time Attribution: curated.dim_customer tracks historical customer region intervals (effective_from, effective_to, is_current). Mart 6 (mart_monthly_revenue_region_comparison) contrasts point-in-time regional revenue against current customer region attribution.\n"
        "- Inferred Dimension Members: Orders arriving prior to customer or product master snapshots create inferred dimension rows (is_inferred=TRUE) so valid revenue facts are preserved; attributes resolve automatically when snapshots arrive.\n"
        "- Out-of-Order Incremental MERGE: 21-day lookback windows capture late status changes (e.g., 20-day-old order refunded) and D-4 item corrections using updated_at watermarks.\n"
        "- Schema Contracts & Quarantine: YAML contracts allow additive columns (loyalty_tier) and block breaking renames (unit_price -> price). Malformed rows <=1% (0.05%) route to GCS quarantine; spikes >1% (5%) fail the batch prior to warehouse publication."
    )

    add_h1("4. Zero-Trust PII Governance & GDPR Right-to-Erasure")
    add_p(
        "- PII Isolation: Raw PII is stripped in Spark, tokenized via salted HMAC-SHA256, and isolated in pii_vault.customer_pii.\n"
        "- Column-Level Access Control: Data Catalog policy tags enforce 403 Forbidden for analyst service accounts on both BigQuery pii_vault queries and pii-lookup API calls.\n"
        "- Audited Support Lookups: Support requests to pii-lookup require an explicit business reason, logged immutably to ops_audit.pii_access_audit.\n"
        "- Cross-Layer GDPR Erasure: privacy_deletion_dag purges customer records (verified on CUST-000010) across GCS raw/quarantine files, pii_vault, curated, and marts, returning 404 on subsequent lookups and recording proof in ops_audit.deletion_ledger."
    )

    # Page 3
    pdf.add_page()
    add_h1("5. Design Trade-Offs, Assumptions & Known Limitations")
    add_p(
        "- Trade-Offs: Selected Dataproc Serverless over persistent clusters to reduce idle compute cost (~2.5-min startup trade-off); used GCS conditional object locks over Cloud SQL/Redis to keep infrastructure lightweight; used a single e2-standard-2 Airflow VM instead of Cloud Composer so cold deployment typically completes in <20 minutes.\n"
        "- Assumptions: Deterministic salted HMAC tokenization across batches; 21-day lookback covers standard late refunds/corrections (older dates use replay.sh); UTC canonical timestamps.\n"
        "- Known Limitations: BigQuery retains physical time-travel snapshots for 7 days after active GDPR deletion; GCS optimistic rate-limiter retries increase above ~20 concurrent workers."
    )

    add_h1("6. Scaling to 100x Volume & Estimated GCP Spend")
    add_p(
        "- 100x Scale Architecture: Replace polling API extraction and CSV drops with Pub/Sub + Dataflow/Spark Structured Streaming fed by Debezium CDC; adopt BigQuery Storage Write API upserts and Materialized Views + BI Engine; migrate orchestration to Cloud Composer 3; upgrade PII protection to Cloud KMS envelope encryption with per-customer crypto-shredding.\n"
        "- Estimated GCP Spend (~$5.10 USD total across ~28h build & E2E verification): Dataproc Serverless ~$2.55, Compute Engine Airflow VM ~$1.90, Cloud Run ~$0.25, Artifact Registry/Secret Manager/Monitoring ~$0.20, GCS ~$0.15, BigQuery ~$0.05 (~$0.00/day post-teardown)."
    )

    add_h1("7. End-to-End Verification Matrix (12/12 Scenarios Passed)")
    add_p(
        "All 12 acceptance scenarios were verified against live GCP services (evidence in docs/evidence/scenario_01.md .. scenario_12.md):\n"
        "01. Extractor crash at page 50 & atomic resume (PASSED)\n"
        "02. API chaos at 30% 429s + 10% 5xx (PASSED)\n"
        "03. 14-day parallel backfill under 4.5 RPS GCS rate limiter (PASSED)\n"
        "04. 20-day late order refund incremental MERGE & mart rebuild (PASSED)\n"
        "05. 5h late items (PROVISIONAL -> FINAL) & D-4 correction file (PASSED)\n"
        "06. Inferred dimension member creation & snapshot resolution (PASSED)\n"
        "07. Mid-month customer region move & Query 6 PIT vs. Current attribution (PASSED)\n"
        "08. 0.05% malformed rows quarantined vs. 5% malformed rows blocked (PASSED)\n"
        "09. Additive loyalty_tier vs. breaking unit_price rename block (PASSED)\n"
        "10. Concurrent same-date run mutual exclusion via GCS lease (PASSED)\n"
        "11. Analyst PII denial (403) vs. Support audited lookup (200 + audit row) (PASSED)\n"
        "12. Cross-layer GDPR deletion for CUST-000010 (404 post-erasure + ledger) (PASSED)"
    )

    pdf.output("docs/Architecture_and_Analysis.pdf")
    print("Generated docs/Architecture_and_Analysis.pdf successfully.")


if __name__ == "__main__":
    generate()