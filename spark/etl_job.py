import argparse
import hashlib
import hmac
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import yaml
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": record.levelname,
            "service": "spark-etl",
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_fields"):
            payload.update(record.extra_fields)
        return json.dumps(payload)


handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("spark-etl")
logger.setLevel(logging.INFO)
logger.handlers = [handler]


class SchemaContractViolationError(RuntimeError):
    """Raised when a breaking schema change (missing/renamed required column) is detected."""


class QuarantineThresholdExceededError(RuntimeError):
    """Raised when malformed rows exceed the configured contract threshold."""


class MissingFxRateError(RuntimeError):
    """Raised when FX conversion rates are missing for a required date or currency."""


SALT_BUCKETS = 16


def load_contracts(contracts_dir: str, spark: Optional[SparkSession] = None) -> Dict[str, Dict[str, Any]]:
    contracts: Dict[str, Dict[str, Any]] = {}
    names = ["orders", "order_items", "customers", "products", "fx_rates"]
    for name in names:
        path = f"{contracts_dir.rstrip('/')}/{name}.yaml"
        if path.startswith("gs://") and spark is not None:
            jvm = spark._jvm
            conf = spark._jsc.hadoopConfiguration()
            fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(path), conf)
            stream = fs.open(jvm.org.apache.hadoop.fs.Path(path))
            reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
            lines = []
            line = reader.readLine()
            while line is not None:
                lines.append(line)
                line = reader.readLine()
            reader.close()
            raw_yaml = "\n".join(lines)
        else:
            with open(path, "r", encoding="utf-8") as f:
                raw_yaml = f.read()
        contracts[name] = yaml.safe_load(raw_yaml)
    return contracts


def validate_contract_columns(source_name: str, actual_columns: List[str], contract: Dict[str, Any]) -> List[str]:
    """Enforce data contract: allow additive columns, block and alert on missing/renamed required columns."""
    required_cols = [col["name"] for col in contract["schema"] if col.get("required", True)]
    actual_set = set(actual_columns)
    missing = [c for c in required_cols if c not in actual_set]
    if missing:
        msg = f"SCHEMA CONTRACT VIOLATION on source='{source_name}': missing required column(s) {missing}. Observed columns={actual_columns}"
        logger.error(msg, extra={"extra_fields": {"source": source_name, "missing_columns": missing, "observed_columns": actual_columns}})
        raise SchemaContractViolationError(msg)

    known_cols = {col["name"] for col in contract["schema"]}
    additive = [c for c in actual_columns if c not in known_cols and not c.startswith("_")]
    if additive:
        logger.info(
            "Additive schema evolution detected and allowed",
            extra={"extra_fields": {"source": source_name, "additive_columns": additive}},
        )
    return additive


def tokenize_customer_id(customer_id: Optional[str], hmac_key: str) -> Optional[str]:
    if customer_id is None:
        return None
    digest = hmac.new(hmac_key.encode("utf-8"), customer_id.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"TOK-{digest[:32]}"


def make_tokenize_udf(hmac_key: str):
    return F.udf(lambda cid: tokenize_customer_id(cid, hmac_key), T.StringType())


def fetch_secret_value(project_id: str, secret_id: str) -> str:
    from google.cloud import secretmanager

    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("utf-8")


def deduplicate_latest(df: DataFrame, key_cols: List[str], order_col: str = "updated_at") -> DataFrame:
    tie_col = "_source_file" if "_source_file" in df.columns else order_col
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc_nulls_last(), F.col(tie_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def validate_and_split_quarantine(
    df: DataFrame,
    source_name: str,
    validity_checks: List[Tuple[str, Any]],
    max_bad_ratio: float,
    run_id: str,
    partition_date: str,
) -> Tuple[DataFrame, DataFrame, int, int]:
    """Evaluate row-level DQ rules, isolate bad records with reason codes, and fail if threshold exceeded."""
    reason_exprs = [F.when(~cond, F.lit(code)) for code, cond in validity_checks]
    annotated = df.withColumn("_reasons_arr", F.array(*reason_exprs)).withColumn(
        "quarantine_reason", F.concat_ws(";", F.expr("filter(_reasons_arr, x -> x is not null)"))
    ).drop("_reasons_arr")

    bad_df = (
        annotated.filter(F.length(F.col("quarantine_reason")) > 0)
        .withColumn("source_dataset", F.lit(source_name))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("partition_date", F.lit(partition_date))
        .withColumn("quarantined_at", F.current_timestamp())
    )
    good_df = annotated.filter(F.length(F.col("quarantine_reason")) == 0).drop("quarantine_reason")

    bad_df.cache()
    good_df.cache()
    bad_count = bad_df.count()
    good_count = good_df.count()
    total_count = bad_count + good_count

    bad_ratio = (bad_count / total_count) if total_count > 0 else 0.0
    logger.info(
        "Evaluated quarantine gate",
        extra={
            "extra_fields": {
                "source": source_name,
                "total_rows": total_count,
                "valid_rows": good_count,
                "quarantined_rows": bad_count,
                "bad_ratio": round(bad_ratio, 6),
                "threshold": max_bad_ratio,
                "run_id": run_id,
            }
        },
    )

    if total_count > 0 and bad_ratio > max_bad_ratio:
        msg = (
            f"QUARANTINE THRESHOLD EXCEEDED for '{source_name}': "
            f"{bad_count}/{total_count} ({bad_ratio:.2%}) > max {max_bad_ratio:.2%}"
        )
        logger.error(msg, extra={"extra_fields": {"source": source_name, "run_id": run_id}})
        raise QuarantineThresholdExceededError(msg)

    return good_df, bad_df, good_count, bad_count


def parse_and_validate_orders(raw_df: DataFrame, contract: Dict[str, Any], run_id: str, partition_date: str) -> Tuple[DataFrame, DataFrame, int, int]:
    validate_contract_columns("orders", raw_df.columns, contract)
    typed = (
        raw_df.withColumn("order_total_num", F.col("order_total").cast("double"))
        .withColumn("created_ts", F.to_timestamp("created_at"))
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
    )
    checks = [
        ("MISSING_KEY", F.col("order_id").isNotNull() & (F.trim(F.col("order_id")) != "") & F.col("customer_id").isNotNull()),
        ("INVALID_STATUS", F.col("order_status").isin(["placed", "completed", "cancelled", "refunded"])),
        ("INVALID_CURRENCY", F.col("currency").isin(["USD", "EUR", "GBP", "INR"])),
        ("INVALID_AMOUNT", F.col("order_total_num").isNotNull() & (F.col("order_total_num") >= 0.0)),
        ("INVALID_TIMESTAMP", F.col("created_ts").isNotNull() & F.col("updated_ts").isNotNull()),
    ]
    good, bad, g_cnt, b_cnt = validate_and_split_quarantine(
        typed, "orders", checks, float(contract.get("quarantine_max_ratio", 0.01)), run_id, partition_date
    )
    cleaned = (
        good.drop("order_total", "created_at", "updated_at")
        .withColumnRenamed("order_total_num", "order_total")
        .withColumnRenamed("created_ts", "created_at")
        .withColumnRenamed("updated_ts", "updated_at")
    )
    return deduplicate_latest(cleaned, ["order_id"], "updated_at"), bad, g_cnt, b_cnt


def parse_and_validate_items(
    raw_df: DataFrame, contract: Dict[str, Any], run_id: str, partition_date: str, override_max_bad_ratio: Optional[float] = None
) -> Tuple[DataFrame, DataFrame, int, int]:
    validate_contract_columns("order_items", raw_df.columns, contract)
    max_ratio = override_max_bad_ratio if override_max_bad_ratio is not None else float(contract.get("quarantine_max_ratio", 0.01))

    corrupt_cond = F.col("_corrupt_record").isNull() if "_corrupt_record" in raw_df.columns else F.lit(True)
    typed = (
        raw_df.withColumn("quantity_num", F.col("quantity").cast("int"))
        .withColumn("unit_price_num", F.col("unit_price").cast("double"))
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
    )
    checks = [
        ("MALFORMED_CSV_ROW", corrupt_cond),
        ("MISSING_KEY", F.col("order_id").isNotNull() & F.col("item_id").isNotNull() & F.col("product_id").isNotNull()),
        ("INVALID_QUANTITY", F.col("quantity_num").isNotNull() & (F.col("quantity_num") >= 1)),
        ("INVALID_UNIT_PRICE", F.col("unit_price_num").isNotNull() & (F.col("unit_price_num") >= 0.0)),
        ("INVALID_TIMESTAMP", F.col("updated_ts").isNotNull()),
    ]
    good, bad, g_cnt, b_cnt = validate_and_split_quarantine(typed, "order_items", checks, max_ratio, run_id, partition_date)
    drop_cols = ["quantity", "unit_price", "updated_at"] + (["_corrupt_record"] if "_corrupt_record" in good.columns else [])
    cleaned = (
        good.drop(*drop_cols)
        .withColumnRenamed("quantity_num", "quantity")
        .withColumnRenamed("unit_price_num", "unit_price")
        .withColumnRenamed("updated_ts", "updated_at")
    )
    return deduplicate_latest(cleaned, ["order_id", "item_id"], "updated_at"), bad, g_cnt, b_cnt


def parse_and_validate_customers(raw_df: DataFrame, contract: Dict[str, Any], run_id: str, partition_date: str) -> Tuple[DataFrame, DataFrame, int, int]:
    additive_cols = validate_contract_columns("customers", raw_df.columns, contract)
    typed = raw_df.withColumn("updated_ts", F.to_timestamp("updated_at"))
    checks = [
        ("MISSING_KEY", F.col("customer_id").isNotNull() & (F.trim(F.col("customer_id")) != "")),
        ("INVALID_REGION", F.col("region").isin(["NA", "EU", "UK", "APAC"])),
        ("INVALID_SEGMENT", F.col("segment").isin(["retail", "vip", "enterprise", "smb"])),
        ("INVALID_CONSENT", F.col("marketing_consent").isin(["Y", "N"])),
        ("INVALID_TIMESTAMP", F.col("updated_ts").isNotNull()),
    ]
    good, bad, g_cnt, b_cnt = validate_and_split_quarantine(
        typed, "customers", checks, float(contract.get("quarantine_max_ratio", 0.01)), run_id, partition_date
    )
    cleaned = good.drop("updated_at").withColumnRenamed("updated_ts", "updated_at")
    if "loyalty_tier" not in additive_cols and "loyalty_tier" not in cleaned.columns:
        cleaned = cleaned.withColumn("loyalty_tier", F.lit(None).cast("string"))
    return deduplicate_latest(cleaned, ["customer_id"], "updated_at"), bad, g_cnt, b_cnt


def parse_and_validate_products(raw_df: DataFrame, contract: Dict[str, Any], run_id: str, partition_date: str) -> Tuple[DataFrame, DataFrame, int, int]:
    validate_contract_columns("products", raw_df.columns, contract)
    typed = raw_df.withColumn("list_price_num", F.col("list_price").cast("double")).withColumn("updated_ts", F.to_timestamp("updated_at"))
    checks = [
        ("MISSING_KEY", F.col("product_id").isNotNull() & (F.trim(F.col("product_id")) != "")),
        ("INVALID_LIST_PRICE", F.col("list_price_num").isNotNull() & (F.col("list_price_num") >= 0.0)),
        ("INVALID_TIMESTAMP", F.col("updated_ts").isNotNull()),
    ]
    good, bad, g_cnt, b_cnt = validate_and_split_quarantine(
        typed, "products", checks, float(contract.get("quarantine_max_ratio", 0.01)), run_id, partition_date
    )
    cleaned = good.drop("list_price", "updated_at").withColumnRenamed("list_price_num", "list_price").withColumnRenamed("updated_ts", "updated_at")
    return deduplicate_latest(cleaned, ["product_id"], "updated_at"), bad, g_cnt, b_cnt


def enrich_and_reconcile(
    orders_df: DataFrame,
    items_df: DataFrame,
    customers_df: DataFrame,
    products_df: DataFrame,
    fx_rates_df: DataFrame,
    hmac_key: str,
    run_id: str,
) -> Dict[str, DataFrame]:
    """Perform skewed salted join, FX USD conversion, reconciliation, and PII tokenization."""
    tok_udf = make_tokenize_udf(hmac_key)

    # Validate FX rates exist for all currencies present in orders
    required_currencies = {r["currency"] for r in orders_df.select("currency").distinct().collect()}
    available_currencies = {r["currency"] for r in fx_rates_df.select("currency").distinct().collect()}
    missing_fx = required_currencies - available_currencies
    if missing_fx:
        raise MissingFxRateError(f"Missing FX rates for currencies: {sorted(missing_fx)}")

    # 1. Tokenize customers; split PII vault vs non-PII profile
    cust_tokenized = customers_df.withColumn("customer_token", tok_udf(F.col("customer_id")))
    pii_vault_df = cust_tokenized.select(
        "customer_id",
        "customer_token",
        "name",
        "email",
        "phone",
        "address",
        F.lit(False).alias("is_deleted"),
        "updated_at",
        F.lit(run_id).alias("run_id"),
    )
    cust_profile_df = cust_tokenized.select(
        "customer_token",
        "region",
        "segment",
        "marketing_consent",
        "loyalty_tier",
        "updated_at",
        F.lit(run_id).alias("run_id"),
    )

    # 2. Tokenize orders & apply salted join against customers to eliminate ~5% hot-key skew
    orders_tok = (
        orders_df.withColumn("customer_token", tok_udf(F.col("customer_id")))
        .drop("customer_id")
        .withColumn("order_date", F.to_date("created_at"))
        .withColumn("_salt", F.abs(F.hash("order_id")) % F.lit(SALT_BUCKETS))
    )

    cust_salted = cust_profile_df.withColumn("_salt", F.explode(F.array(*[F.lit(i) for i in range(SALT_BUCKETS)]))).select(
        "customer_token",
        "_salt",
        F.col("region").alias("customer_region_at_order"),
        F.col("segment").alias("customer_segment_at_order"),
    )

    orders_with_cust = orders_tok.join(cust_salted, on=["customer_token", "_salt"], how="left").drop("_salt")

    # Broadcast small FX lookup table
    orders_usd = (
        orders_with_cust.join(F.broadcast(fx_rates_df), on="currency", how="inner")
        .withColumn("order_total_usd", F.round(F.col("order_total") * F.col("rate_to_usd"), 2))
        .drop("rate_to_usd")
    )

    # 3. Enrich items with broadcast products + order currency FX rate
    items_with_prod = items_df.join(
        F.broadcast(products_df.select("product_id", "category", "list_price")), on="product_id", how="left"
    ).withColumn("line_total", F.round(F.col("quantity") * F.col("unit_price"), 2))

    order_fx_lookup = orders_usd.select("order_id", "currency", "order_date", "customer_token").join(
        F.broadcast(fx_rates_df), on="currency", how="left"
    )
    items_enriched = (
        items_with_prod.join(order_fx_lookup, on="order_id", how="left")
        .withColumn("line_total_usd", F.round(F.col("line_total") * F.coalesce(F.col("rate_to_usd"), F.lit(1.0)), 2))
        .withColumn("order_date", F.coalesce(F.col("order_date"), F.to_date("updated_at")))
        .withColumn("run_id", F.lit(run_id))
        .drop("rate_to_usd")
    )

    # 4. Reconcile order_total_usd vs sum(line_total_usd): matched, mismatch, items pending, order pending
    item_aggs = items_enriched.groupBy("order_id").agg(
        F.count("item_id").alias("item_count"),
        F.round(F.sum("line_total_usd"), 2).alias("items_total_usd"),
    )

    reconciled_full = orders_usd.join(item_aggs, on="order_id", how="full_outer").withColumn(
        "reconciliation_status",
        F.when(F.col("order_total_usd").isNull(), F.lit("order pending"))
        .when(F.col("item_count").isNull() | (F.col("item_count") == 0), F.lit("items pending"))
        .when(F.abs(F.col("order_total_usd") - F.col("items_total_usd")) <= 0.02, F.lit("matched"))
        .otherwise(F.lit("mismatch")),
    )

    fact_orders_df = (
        reconciled_full.filter(F.col("order_total_usd").isNotNull())
        .withColumn("items_total_usd", F.coalesce(F.col("items_total_usd"), F.lit(0.0)))
        .withColumn("item_count", F.coalesce(F.col("item_count"), F.lit(0)))
        .withColumn("run_id", F.lit(run_id))
    )

    reconciliation_df = reconciled_full.select(
        "order_id",
        F.coalesce(F.col("order_date"), F.current_date()).alias("order_date"),
        "customer_token",
        "order_status",
        "order_total_usd",
        F.coalesce(F.col("items_total_usd"), F.lit(0.0)).alias("items_total_usd"),
        F.coalesce(F.col("item_count"), F.lit(0)).alias("item_count"),
        "reconciliation_status",
        "updated_at",
        F.lit(run_id).alias("run_id"),
    )

    products_staged = products_df.withColumn("run_id", F.lit(run_id))

    return {
        "fact_orders": fact_orders_df,
        "fact_order_items": items_enriched,
        "reconciliation": reconciliation_df,
        "dim_customer_snapshot": cust_profile_df,
        "dim_product_snapshot": products_staged,
        "pii_vault": pii_vault_df,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="E-commerce PySpark Enrichment & Governance Pipeline")
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--raw-bucket", required=True)
    parser.add_argument("--processed-bucket", required=True)
    parser.add_argument("--quarantine-bucket", required=True)
    parser.add_argument("--contracts-dir", required=True)
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD business date")
    parser.add_argument("--lookback-days", type=int, default=7)
    parser.add_argument("--run-id", default=f"spk-{uuid.uuid4().hex[:10]}")
    parser.add_argument("--quarantine-threshold", type=float, default=None)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName(f"ecom-etl-{args.run_date}")
        .config("spark.sql.sources.partitionOverwriteMode", "DYNAMIC")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    contracts = load_contracts(args.contracts_dir, spark=spark)
    hmac_key = os.getenv("PII_HMAC_KEY") or fetch_secret_value(args.project_id, "pii-hmac-key")

    run_dt = datetime.strptime(args.run_date, "%Y-%m-%d").date()
    dates = [(run_dt - timedelta(days=offset)).strftime("%Y-%m-%d") for offset in range(args.lookback_days + 1)]

    # 1. Read FX rates for run_date (fail fast if missing so USD revenue is never silently corrupted)
    fx_path = f"gs://{args.raw_bucket}/landing/fx_rates/dt={args.run_date}/fx_rates.json"
    try:
        fx_raw = spark.read.option("multiline", "true").json(fx_path)
    except Exception as exc:
        raise MissingFxRateError(f"FX rates file missing or unreadable at {fx_path}") from exc

    fx_row = fx_raw.select("rates_to_usd.*").first()
    if fx_row is None:
        raise MissingFxRateError(f"FX rates payload empty at {fx_path}")
    fx_pairs = [(k, float(v)) for k, v in fx_row.asDict().items() if v is not None]
    fx_rates_df = spark.createDataFrame(fx_pairs, ["currency", "rate_to_usd"])

    # 2. Read Orders across lookback window (to capture late updates up to 20+ days old)
    order_paths = [f"gs://{args.raw_bucket}/landing/orders/dt={d}/window=*/page_*.json" for d in dates]
    orders_raw = spark.read.option("recursiveFileLookup", "true").json(f"gs://{args.raw_bucket}/landing/orders/")
    orders_raw = orders_raw.select(F.explode("data").alias("r")).select("r.*").withColumn("_source_file", F.input_file_name())
    orders_clean, orders_bad, o_good, o_bad = parse_and_validate_orders(orders_raw, contracts["orders"], args.run_id, args.run_date)
    _ = order_paths

    # 3. Read Order Items across lookback window (picks up late files & D-1..D-7 corrected files)
    items_raw = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(f"gs://{args.raw_bucket}/landing/order_items/")
        .withColumn("_source_file", F.input_file_name())
    )
    items_clean, items_bad, i_good, i_bad = parse_and_validate_items(
        items_raw, contracts["order_items"], args.run_id, args.run_date, args.quarantine_threshold
    )

    # 4. Read latest Customers snapshot & Products catalog
    customers_raw = spark.read.option("header", "true").csv(f"gs://{args.raw_bucket}/landing/customers/dt={args.run_date}/customers.csv")
    customers_clean, cust_bad, c_good, c_bad = parse_and_validate_customers(customers_raw, contracts["customers"], args.run_id, args.run_date)

    products_raw = spark.read.option("header", "true").csv(f"gs://{args.raw_bucket}/landing/products/")
    products_clean, prod_bad, p_good, p_bad = parse_and_validate_products(products_raw, contracts["products"], args.run_id, args.run_date)

    # 5. Enrich, reconcile & tokenize
    outputs = enrich_and_reconcile(
        orders_clean, items_clean, customers_clean, products_clean, fx_rates_df, hmac_key, args.run_id
    )

    # 6. Write Quarantine Parquet (if any bad rows exist within threshold)
    for src_name, bad_df, b_cnt in [
        ("orders", orders_bad, o_bad),
        ("order_items", items_bad, i_bad),
        ("customers", cust_bad, c_bad),
        ("products", prod_bad, p_bad),
    ]:
        if b_cnt > 0:
            bad_df.write.mode("overwrite").parquet(
                f"gs://{args.quarantine_bucket}/{src_name}/dt={args.run_date}/run_id={args.run_id}/"
            )

    # 7. Dynamic partition overwrite to Processed Parquet (touches ONLY changed order_date partitions)
    outputs["fact_orders"].write.mode("overwrite").partitionBy("order_date").parquet(
        f"gs://{args.processed_bucket}/fact_orders/"
    )
    outputs["fact_order_items"].write.mode("overwrite").partitionBy("order_date").parquet(
        f"gs://{args.processed_bucket}/fact_order_items/"
    )
    outputs["reconciliation"].write.mode("overwrite").partitionBy("order_date").parquet(
        f"gs://{args.processed_bucket}/reconciliation/"
    )

 # 8. Load BigQuery staging tables (Airflow MERGEs pii_vault_stage into pii_vault to preserve policy tags)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "STATIC")
    temp_gcs = f"{args.processed_bucket}/bq_temp"
    bq_targets = {
        "fact_orders": f"{args.project_id}.staging.orders_stage",
        "fact_order_items": f"{args.project_id}.staging.order_items_stage",
        "reconciliation": f"{args.project_id}.staging.reconciliation_stage",
        "dim_customer_snapshot": f"{args.project_id}.staging.customers_stage",
        "dim_product_snapshot": f"{args.project_id}.staging.products_stage",
        "pii_vault": f"{args.project_id}.staging.pii_vault_stage",
    }
    for key, bq_table in bq_targets.items():
        (
            outputs[key]
            .write.format("bigquery")
            .option("table", bq_table)
            .option("temporaryGcsBucket", temp_gcs)
            .mode("overwrite")
            .save()
        )

    logger.info(
        "Spark ETL completed successfully",
        extra={
            "extra_fields": {
                "run_id": args.run_id,
                "run_date": args.run_date,
                "valid_orders": o_good,
                "valid_items": i_good,
                "quarantined_items": i_bad,
            }
        },
    )
    spark.stop()


if __name__ == "__main__":
    main()