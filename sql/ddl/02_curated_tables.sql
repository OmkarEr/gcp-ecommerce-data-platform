CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.curated.dim_customer` (
  customer_sk STRING NOT NULL OPTIONS(description="Surrogate version key (customer_token + effective_from)"),
  customer_token STRING NOT NULL OPTIONS(description="HMAC-SHA256 keyed customer token (no raw PII)"),
  region STRING NOT NULL OPTIONS(description="Customer geographic region (NA, EU, UK, APAC, or UNKNOWN)"),
  segment STRING NOT NULL OPTIONS(description="Customer segment (retail, vip, enterprise, smb, or unknown)"),
  marketing_consent STRING NOT NULL OPTIONS(description="Marketing opt-in status (Y or N)"),
  loyalty_tier STRING OPTIONS(description="Optional additive attribute from CRM snapshot"),
  effective_from TIMESTAMP NOT NULL OPTIONS(description="SCD2 version start timestamp (UTC)"),
  effective_to TIMESTAMP NOT NULL OPTIONS(description="SCD2 version end timestamp (9999-12-31 for current)"),
  is_current BOOL NOT NULL OPTIONS(description="True for the active customer version"),
  is_inferred BOOL NOT NULL OPTIONS(description="True when inferred from orders prior to CRM snapshot"),
  is_deleted BOOL NOT NULL OPTIONS(description="True when customer has been erased per privacy request"),
  run_id STRING NOT NULL OPTIONS(description="Pipeline run ID that created or updated this version")
)
CLUSTER BY customer_token, is_current
OPTIONS(
  description="SCD Type 2 customer dimension with inferred-member support and tokenized keys",
  labels=[("owner", "data-engineering"), ("classification", "confidential")]
);

CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.curated.dim_product` (
  product_sk STRING NOT NULL OPTIONS(description="Surrogate version key (product_id + effective_from)"),
  product_id STRING NOT NULL OPTIONS(description="Natural product identifier"),
  product_name STRING NOT NULL OPTIONS(description="Product display name"),
  category STRING NOT NULL OPTIONS(description="Product catalog category"),
  list_price FLOAT64 NOT NULL OPTIONS(description="Catalog list price"),
  effective_from TIMESTAMP NOT NULL OPTIONS(description="SCD2 version start timestamp (UTC)"),
  effective_to TIMESTAMP NOT NULL OPTIONS(description="SCD2 version end timestamp (9999-12-31 for current)"),
  is_current BOOL NOT NULL OPTIONS(description="True for the active product version"),
  is_inferred BOOL NOT NULL OPTIONS(description="True when inferred from sales prior to catalog drop"),
  run_id STRING NOT NULL OPTIONS(description="Pipeline run ID that created or updated this version")
)
CLUSTER BY product_id, is_current
OPTIONS(
  description="SCD Type 2 product catalog dimension with inferred-member support",
  labels=[("owner", "data-engineering"), ("classification", "internal")]
);

CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.curated.fact_orders` (
  order_id STRING NOT NULL OPTIONS(description="Natural order identifier"),
  order_date DATE NOT NULL OPTIONS(description="UTC order creation date (partition key)"),
  customer_token STRING NOT NULL OPTIONS(description="HMAC-SHA256 keyed customer token"),
  order_status STRING NOT NULL OPTIONS(description="Current order lifecycle status (placed, completed, cancelled, refunded)"),
  currency STRING NOT NULL OPTIONS(description="Original transaction currency"),
  order_total FLOAT64 NOT NULL OPTIONS(description="Order total in original currency"),
  order_total_usd FLOAT64 NOT NULL OPTIONS(description="Order total converted to USD"),
  items_total_usd FLOAT64 NOT NULL OPTIONS(description="Sum of associated line items in USD"),
  item_count INT64 NOT NULL OPTIONS(description="Number of line items linked to order"),
  reconciliation_status STRING NOT NULL OPTIONS(description="matched, mismatch, or items pending"),
  customer_region_at_order STRING OPTIONS(description="Point-in-time customer region when order was placed"),
  customer_segment_at_order STRING OPTIONS(description="Point-in-time customer segment when order was placed"),
  created_at TIMESTAMP NOT NULL OPTIONS(description="Order creation timestamp (UTC)"),
  updated_at TIMESTAMP NOT NULL OPTIONS(description="Latest upstream order mutation timestamp (UTC)"),
  run_id STRING NOT NULL OPTIONS(description="Lineage run ID")
)
PARTITION BY order_date
CLUSTER BY customer_token, order_status
OPTIONS(
  description="Conformed, deduplicated e-commerce orders fact table",
  labels=[("owner", "data-engineering"), ("classification", "confidential")]
);

CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.curated.fact_order_items` (
  order_id STRING NOT NULL OPTIONS(description="Parent order identifier"),
  item_id STRING NOT NULL OPTIONS(description="Line item identifier"),
  order_date DATE NOT NULL OPTIONS(description="Parent order date or item date (partition key)"),
  customer_token STRING OPTIONS(description="Tokenized customer identifier"),
  product_id STRING NOT NULL OPTIONS(description="Purchased product identifier"),
  category STRING OPTIONS(description="Product category at enrichment time"),
  quantity INT64 NOT NULL OPTIONS(description="Units ordered"),
  unit_price FLOAT64 NOT NULL OPTIONS(description="Unit price in original currency"),
  line_total FLOAT64 NOT NULL OPTIONS(description="Line total in original currency"),
  line_total_usd FLOAT64 NOT NULL OPTIONS(description="Line total converted to USD"),
  updated_at TIMESTAMP NOT NULL OPTIONS(description="Latest line item update timestamp (UTC)"),
  run_id STRING NOT NULL OPTIONS(description="Lineage run ID")
)
PARTITION BY order_date
CLUSTER BY product_id, order_id
OPTIONS(
  description="Conformed e-commerce order line items fact table",
  labels=[("owner", "data-engineering"), ("classification", "confidential")]
);

CREATE TABLE IF NOT EXISTS `ecom-de-l3-2612281039.curated.order_reconciliation` (
  order_id STRING NOT NULL OPTIONS(description="Order identifier"),
  order_date DATE NOT NULL OPTIONS(description="Business date (partition key)"),
  customer_token STRING OPTIONS(description="Tokenized customer identifier"),
  order_status STRING OPTIONS(description="Order status if order header has arrived"),
  order_total_usd FLOAT64 OPTIONS(description="Order header total in USD"),
  items_total_usd FLOAT64 NOT NULL OPTIONS(description="Aggregated line items total in USD"),
  item_count INT64 NOT NULL OPTIONS(description="Count of line items"),
  reconciliation_status STRING NOT NULL OPTIONS(description="matched, mismatch, items pending, or order pending"),
  updated_at TIMESTAMP NOT NULL OPTIONS(description="Latest timestamp across order header and items"),
  run_id STRING NOT NULL OPTIONS(description="Lineage run ID")
)
PARTITION BY order_date
CLUSTER BY reconciliation_status, order_id
OPTIONS(
  description="Order-to-line-item financial reconciliation ledger",
  labels=[("owner", "finance-data"), ("classification", "confidential")]
);