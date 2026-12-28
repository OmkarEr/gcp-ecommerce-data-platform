import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../../spark")))

from etl_job import (  # noqa: E402
    QuarantineThresholdExceededError,
    SchemaContractViolationError,
    enrich_and_reconcile,
    load_contracts,
    parse_and_validate_customers,
    parse_and_validate_items,
    parse_and_validate_orders,
    parse_and_validate_products,
    tokenize_customer_id,
)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("unit-test-spark-etl")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def contracts():
    contracts_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../contracts"))
    return load_contracts(contracts_path)


def test_schema_drift_additive_allowed_and_breaking_blocked(spark: SparkSession, contracts) -> None:
    # Additive change on customers ('loyalty_tier') must pass automatically
    cust_df = spark.createDataFrame(
        [
            ("CUST-1", "Alice", "a@test.com", "+1-555-0001", "1 Main St", "NA", "vip", "Y", "2026-12-27 01:00:00", "Gold")
        ],
        ["customer_id", "name", "email", "phone", "address", "region", "segment", "marketing_consent", "updated_at", "loyalty_tier"],
    )
    clean_cust, _, good_cnt, _ = parse_and_validate_customers(cust_df, contracts["customers"], "run-1", "2026-12-27")
    assert good_cnt == 1
    assert "loyalty_tier" in clean_cust.columns

    # Breaking change on order_items ('unit_price' renamed to 'price') must fail before processing
    broken_items_df = spark.createDataFrame(
        [("ORD-1", "ITEM-1", "P101", "2", "50.00", "2026-12-27 01:00:00")],
        ["order_id", "item_id", "product_id", "quantity", "price", "updated_at"],
    )
    with pytest.raises(SchemaContractViolationError, match="unit_price"):
        parse_and_validate_items(broken_items_df, contracts["order_items"], "run-1", "2026-12-27")


def test_quarantine_threshold_enforcement(spark: SparkSession, contracts) -> None:
    # 1 bad row out of 20 = 5% -> exceeds 1% threshold and must raise
    rows = [("ORD-1", f"ITEM-{i}", "P101", "1", "10.00", "2026-12-27 01:00:00") for i in range(19)]
    rows.append(("ORD-1", "ITEM-BAD", "P101", "NOT_INT", "10.00", "2026-12-27 01:00:00"))
    df = spark.createDataFrame(rows, ["order_id", "item_id", "product_id", "quantity", "unit_price", "updated_at"])

    with pytest.raises(QuarantineThresholdExceededError):
        parse_and_validate_items(df, contracts["order_items"], "run-1", "2026-12-27", override_max_bad_ratio=0.01)

    # With a 10% threshold, it quarantines the 1 bad row and keeps 19 valid rows
    good_df, bad_df, g_cnt, b_cnt = parse_and_validate_items(
        df, contracts["order_items"], "run-1", "2026-12-27", override_max_bad_ratio=0.10
    )
    assert g_cnt == 19
    assert b_cnt == 1
    assert bad_df.collect()[0]["quarantine_reason"] == "INVALID_QUANTITY"


def test_reconciliation_statuses_and_pii_tokenization(spark: SparkSession, contracts) -> None:
    orders_raw = spark.createDataFrame(
        [
            ("ORD-MATCH", "CUST-1", "completed", "100.00", "EUR", "2026-12-27T10:00:00Z", "2026-12-27T10:05:00Z"),
            ("ORD-MISMATCH", "CUST-1", "completed", "200.00", "USD", "2026-12-27T10:00:00Z", "2026-12-27T10:05:00Z"),
            ("ORD-NO-ITEMS", "CUST-1", "placed", "50.00", "USD", "2026-12-27T10:00:00Z", "2026-12-27T10:05:00Z"),
        ],
        ["order_id", "customer_id", "order_status", "order_total", "currency", "created_at", "updated_at"],
    )
    items_raw = spark.createDataFrame(
        [
            ("ORD-MATCH", "I-1", "P101", "2", "50.00", "2026-12-27 10:01:00"),
            ("ORD-MISMATCH", "I-2", "P101", "1", "150.00", "2026-12-27 10:01:00"),
            ("ORD-ORPHAN", "I-3", "P101", "1", "25.00", "2026-12-27 10:01:00"),
        ],
        ["order_id", "item_id", "product_id", "quantity", "unit_price", "updated_at"],
    )
    cust_raw = spark.createDataFrame(
        [("CUST-1", "Jane Doe", "jane@example.com", "+1-555-9999", "99 Elm St", "EU", "retail", "Y", "2026-12-27 01:00:00")],
        ["customer_id", "name", "email", "phone", "address", "region", "segment", "marketing_consent", "updated_at"],
    )
    prod_raw = spark.createDataFrame(
        [("P101", "Desk Lamp", "Home", "50.00", "2026-11-29 00:00:00")],
        ["product_id", "product_name", "category", "list_price", "updated_at"],
    )
    fx_df = spark.createDataFrame([("USD", 1.0), ("EUR", 1.10)], ["currency", "rate_to_usd"])

    orders_c, _, _, _ = parse_and_validate_orders(orders_raw, contracts["orders"], "run-1", "2026-12-27")
    items_c, _, _, _ = parse_and_validate_items(items_raw, contracts["order_items"], "run-1", "2026-12-27")
    cust_c, _, _, _ = parse_and_validate_customers(cust_raw, contracts["customers"], "run-1", "2026-12-27")
    prod_c, _, _, _ = parse_and_validate_products(prod_raw, contracts["products"], "run-1", "2026-12-27")

    out = enrich_and_reconcile(orders_c, items_c, cust_c, prod_c, fx_df, hmac_key="secret-key-123", run_id="run-1")

    # Verify PII is stripped from fact_orders and replaced with stable HMAC token
    fact_cols = out["fact_orders"].columns
    assert "customer_id" not in fact_cols
    assert "email" not in fact_cols
    expected_tok = tokenize_customer_id("CUST-1", "secret-key-123")

    rec_map = {r["order_id"]: r["reconciliation_status"] for r in out["reconciliation"].collect()}
    assert rec_map == {
        "ORD-MATCH": "matched",
        "ORD-MISMATCH": "mismatch",
        "ORD-NO-ITEMS": "items pending",
        "ORD-ORPHAN": "order pending",
    }

    match_row = out["fact_orders"].filter("order_id = 'ORD-MATCH'").collect()[0]
    assert match_row["customer_token"] == expected_tok
    assert match_row["order_total_usd"] == 110.0  # 100 EUR * 1.10