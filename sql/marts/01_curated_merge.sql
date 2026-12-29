DECLARE max_ts TIMESTAMP DEFAULT TIMESTAMP('9999-12-31 23:59:59 UTC');
DECLARE epoch_ts TIMESTAMP DEFAULT TIMESTAMP('1970-01-01 00:00:00 UTC');

-- 1. Merge PII Vault (never overwrite records marked is_deleted = TRUE)
MERGE `ecom-de-l3-2612281039.pii_vault.customer_pii` T
USING `ecom-de-l3-2612281039.staging.pii_vault_stage` S
ON T.customer_id = S.customer_id
WHEN MATCHED AND NOT T.is_deleted AND S.updated_at >= T.updated_at THEN
  UPDATE SET
    customer_token = S.customer_token,
    name = S.name,
    email = S.email,
    phone = S.phone,
    address = S.address,
    updated_at = S.updated_at,
    run_id = S.run_id
WHEN NOT MATCHED THEN
  INSERT (customer_id, customer_token, name, email, phone, address, is_deleted, updated_at, run_id)
  VALUES (S.customer_id, S.customer_token, S.name, S.email, S.phone, S.address, FALSE, S.updated_at, S.run_id);

-- 2A. Resolve inferred dim_customer members now present in CRM snapshot
UPDATE `ecom-de-l3-2612281039.curated.dim_customer` T
SET
  region = S.region,
  segment = S.segment,
  marketing_consent = S.marketing_consent,
  loyalty_tier = CAST(S.loyalty_tier AS STRING),
  is_inferred = FALSE,
  run_id = @run_id
FROM `ecom-de-l3-2612281039.staging.customers_stage` S
WHERE T.customer_token = S.customer_token
  AND T.is_current = TRUE
  AND T.is_inferred = TRUE
  AND NOT T.is_deleted;

-- 2B. SCD Type 2: Close existing current customer versions whose tracked attributes changed
CREATE TEMP TABLE changed_customers AS
SELECT
  S.customer_token,
  S.region,
  S.segment,
  S.marketing_consent,
  CAST(S.loyalty_tier AS STRING) AS loyalty_tier,
  S.updated_at
FROM `ecom-de-l3-2612281039.staging.customers_stage` S
JOIN `ecom-de-l3-2612281039.curated.dim_customer` T
  ON S.customer_token = T.customer_token
  AND T.is_current = TRUE
  AND T.is_inferred = FALSE
  AND NOT T.is_deleted
WHERE S.updated_at > T.effective_from
  AND (
    T.region != S.region
    OR T.segment != S.segment
    OR T.marketing_consent != S.marketing_consent
    OR COALESCE(T.loyalty_tier, '') != COALESCE(CAST(S.loyalty_tier AS STRING), '')
  );

UPDATE `ecom-de-l3-2612281039.curated.dim_customer` T
SET
  effective_to = C.updated_at,
  is_current = FALSE,
  run_id = @run_id
FROM changed_customers C
WHERE T.customer_token = C.customer_token
  AND T.is_current = TRUE;

-- 2C. Insert new SCD2 versions for changed customers
INSERT INTO `ecom-de-l3-2612281039.curated.dim_customer`
(customer_sk, customer_token, region, segment, marketing_consent, loyalty_tier, effective_from, effective_to, is_current, is_inferred, is_deleted, run_id)
SELECT
  CONCAT(customer_token, '_', CAST(UNIX_SECONDS(updated_at) AS STRING)),
  customer_token,
  region,
  segment,
  marketing_consent,
  loyalty_tier,
  updated_at,
  max_ts,
  TRUE,
  FALSE,
  FALSE,
  @run_id
FROM changed_customers;

-- 2D. Insert brand-new customers from snapshot
INSERT INTO `ecom-de-l3-2612281039.curated.dim_customer`
(customer_sk, customer_token, region, segment, marketing_consent, loyalty_tier, effective_from, effective_to, is_current, is_inferred, is_deleted, run_id)
SELECT
  CONCAT(S.customer_token, '_0'),
  S.customer_token,
  S.region,
  S.segment,
  S.marketing_consent,
  CAST(S.loyalty_tier AS STRING),
  epoch_ts,
  max_ts,
  TRUE,
  FALSE,
  FALSE,
  @run_id
FROM `ecom-de-l3-2612281039.staging.customers_stage` S
WHERE NOT EXISTS (
  SELECT 1 FROM `ecom-de-l3-2612281039.curated.dim_customer` T WHERE T.customer_token = S.customer_token
);

-- 2E. Create inferred customer members for orders arriving before CRM snapshot
INSERT INTO `ecom-de-l3-2612281039.curated.dim_customer`
(customer_sk, customer_token, region, segment, marketing_consent, loyalty_tier, effective_from, effective_to, is_current, is_inferred, is_deleted, run_id)
SELECT DISTINCT
  CONCAT(O.customer_token, '_inferred'),
  O.customer_token,
  'UNKNOWN',
  'unknown',
  'N',
  CAST(NULL AS STRING),
  epoch_ts,
  max_ts,
  TRUE,
  TRUE,
  FALSE,
  @run_id
FROM `ecom-de-l3-2612281039.staging.orders_stage` O
WHERE O.customer_token IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM `ecom-de-l3-2612281039.curated.dim_customer` T WHERE T.customer_token = O.customer_token
  );

-- 3A. Resolve inferred dim_product members when catalog snapshot arrives
UPDATE `ecom-de-l3-2612281039.curated.dim_product` T
SET
  product_name = S.product_name,
  category = S.category,
  list_price = S.list_price,
  is_inferred = FALSE,
  run_id = @run_id
FROM `ecom-de-l3-2612281039.staging.products_stage` S
WHERE T.product_id = S.product_id
  AND T.is_current = TRUE
  AND T.is_inferred = TRUE;

-- 3B. SCD Type 2: Close existing current product versions whose attributes changed
CREATE TEMP TABLE changed_products AS
SELECT
  S.product_id,
  S.product_name,
  S.category,
  S.list_price,
  S.updated_at
FROM `ecom-de-l3-2612281039.staging.products_stage` S
JOIN `ecom-de-l3-2612281039.curated.dim_product` T
  ON S.product_id = T.product_id
  AND T.is_current = TRUE
  AND T.is_inferred = FALSE
WHERE S.updated_at > T.effective_from
  AND (
    T.product_name != S.product_name
    OR T.category != S.category
    OR ABS(T.list_price - S.list_price) > 0.001
  );

UPDATE `ecom-de-l3-2612281039.curated.dim_product` T
SET
  effective_to = C.updated_at,
  is_current = FALSE,
  run_id = @run_id
FROM changed_products C
WHERE T.product_id = C.product_id
  AND T.is_current = TRUE;

INSERT INTO `ecom-de-l3-2612281039.curated.dim_product`
(product_sk, product_id, product_name, category, list_price, effective_from, effective_to, is_current, is_inferred, run_id)
SELECT
  CONCAT(product_id, '_', CAST(UNIX_SECONDS(updated_at) AS STRING)),
  product_id,
  product_name,
  category,
  list_price,
  updated_at,
  max_ts,
  TRUE,
  FALSE,
  @run_id
FROM changed_products;

-- 3C. Insert brand-new products from catalog
INSERT INTO `ecom-de-l3-2612281039.curated.dim_product`
(product_sk, product_id, product_name, category, list_price, effective_from, effective_to, is_current, is_inferred, run_id)
SELECT
  CONCAT(S.product_id, '_0'),
  S.product_id,
  S.product_name,
  S.category,
  S.list_price,
  epoch_ts,
  max_ts,
  TRUE,
  FALSE,
  @run_id
FROM `ecom-de-l3-2612281039.staging.products_stage` S
WHERE NOT EXISTS (
  SELECT 1 FROM `ecom-de-l3-2612281039.curated.dim_product` T WHERE T.product_id = S.product_id
);

-- 3D. Create inferred product members for products sold before catalog arrival
INSERT INTO `ecom-de-l3-2612281039.curated.dim_product`
(product_sk, product_id, product_name, category, list_price, effective_from, effective_to, is_current, is_inferred, run_id)
SELECT DISTINCT
  CONCAT(I.product_id, '_inferred'),
  I.product_id,
  'Unknown Product',
  'Unknown',
  0.0,
  epoch_ts,
  max_ts,
  TRUE,
  TRUE,
  @run_id
FROM `ecom-de-l3-2612281039.staging.order_items_stage` I
WHERE I.product_id IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM `ecom-de-l3-2612281039.curated.dim_product` T WHERE T.product_id = I.product_id
  );

-- 4. Out-of-order-safe incremental MERGE into curated.fact_orders
MERGE `ecom-de-l3-2612281039.curated.fact_orders` T
USING (
  SELECT
    O.order_id,
    O.order_date,
    O.customer_token,
    O.order_status,
    O.currency,
    O.order_total,
    O.order_total_usd,
    O.items_total_usd,
    O.item_count,
    O.reconciliation_status,
    COALESCE(O.customer_region_at_order, D.region, 'UNKNOWN') AS customer_region_at_order,
    COALESCE(O.customer_segment_at_order, D.segment, 'unknown') AS customer_segment_at_order,
    O.created_at,
    O.updated_at
  FROM `ecom-de-l3-2612281039.staging.orders_stage` O
  LEFT JOIN `ecom-de-l3-2612281039.curated.dim_customer` D
    ON O.customer_token = D.customer_token
    AND O.created_at >= D.effective_from
    AND O.created_at < D.effective_to
) S
ON T.order_id = S.order_id
WHEN MATCHED AND S.updated_at >= T.updated_at THEN
  UPDATE SET
    order_date = S.order_date,
    customer_token = S.customer_token,
    order_status = S.order_status,
    currency = S.currency,
    order_total = S.order_total,
    order_total_usd = S.order_total_usd,
    items_total_usd = S.items_total_usd,
    item_count = S.item_count,
    reconciliation_status = S.reconciliation_status,
    customer_region_at_order = CASE
      WHEN S.customer_region_at_order != 'UNKNOWN' THEN S.customer_region_at_order
      ELSE T.customer_region_at_order
    END,
    customer_segment_at_order = CASE
      WHEN S.customer_segment_at_order != 'unknown' THEN S.customer_segment_at_order
      ELSE T.customer_segment_at_order
    END,
    created_at = S.created_at,
    updated_at = S.updated_at,
    run_id = @run_id
WHEN NOT MATCHED THEN
  INSERT (
    order_id, order_date, customer_token, order_status, currency, order_total, order_total_usd,
    items_total_usd, item_count, reconciliation_status, customer_region_at_order,
    customer_segment_at_order, created_at, updated_at, run_id
  )
  VALUES (
    S.order_id, S.order_date, S.customer_token, S.order_status, S.currency, S.order_total, S.order_total_usd,
    S.items_total_usd, S.item_count, S.reconciliation_status, S.customer_region_at_order,
    S.customer_segment_at_order, S.created_at, S.updated_at, @run_id
  );

-- Fix up historical orders whose inferred customer was just resolved
UPDATE `ecom-de-l3-2612281039.curated.fact_orders` O
SET
  customer_region_at_order = D.region,
  customer_segment_at_order = D.segment,
  run_id = @run_id
FROM `ecom-de-l3-2612281039.curated.dim_customer` D
WHERE O.customer_token = D.customer_token
  AND O.created_at >= D.effective_from
  AND O.created_at < D.effective_to
  AND D.is_inferred = FALSE
  AND D.region != 'UNKNOWN'
  AND (O.customer_region_at_order IS NULL OR O.customer_region_at_order = 'UNKNOWN');

-- 5. Out-of-order-safe incremental MERGE into curated.fact_order_items
MERGE `ecom-de-l3-2612281039.curated.fact_order_items` T
USING (
  SELECT
    I.order_id,
    I.item_id,
    I.order_date,
    I.customer_token,
    I.product_id,
    COALESCE(I.category, P.category, 'Unknown') AS category,
    I.quantity,
    I.unit_price,
    I.line_total,
    I.line_total_usd,
    I.updated_at
  FROM `ecom-de-l3-2612281039.staging.order_items_stage` I
  LEFT JOIN `ecom-de-l3-2612281039.curated.dim_product` P
    ON I.product_id = P.product_id AND P.is_current = TRUE
) S
ON T.order_id = S.order_id AND T.item_id = S.item_id
WHEN MATCHED AND S.updated_at >= T.updated_at THEN
  UPDATE SET
    order_date = S.order_date,
    customer_token = COALESCE(S.customer_token, T.customer_token),
    product_id = S.product_id,
    category = CASE WHEN S.category != 'Unknown' THEN S.category ELSE T.category END,
    quantity = S.quantity,
    unit_price = S.unit_price,
    line_total = S.line_total,
    line_total_usd = S.line_total_usd,
    updated_at = S.updated_at,
    run_id = @run_id
WHEN NOT MATCHED THEN
  INSERT (
    order_id, item_id, order_date, customer_token, product_id, category,
    quantity, unit_price, line_total, line_total_usd, updated_at, run_id
  )
  VALUES (
    S.order_id, S.item_id, S.order_date, S.customer_token, S.product_id, S.category,
    S.quantity, S.unit_price, S.line_total, S.line_total_usd, S.updated_at, @run_id
  );

-- 6. Out-of-order-safe incremental MERGE into curated.order_reconciliation
MERGE `ecom-de-l3-2612281039.curated.order_reconciliation` T
USING (
  SELECT
    R.order_id,
    R.order_date,
    R.customer_token,
    R.order_status,
    R.order_total_usd,
    R.items_total_usd,
    R.item_count,
    R.reconciliation_status,
    COALESCE(R.updated_at, I.max_item_updated_at, CURRENT_TIMESTAMP()) AS updated_at
  FROM `ecom-de-l3-2612281039.staging.reconciliation_stage` R
  LEFT JOIN (
    SELECT order_id, MAX(updated_at) AS max_item_updated_at
    FROM `ecom-de-l3-2612281039.staging.order_items_stage`
    GROUP BY order_id
  ) I ON R.order_id = I.order_id
) S
ON T.order_id = S.order_id
WHEN MATCHED AND S.updated_at >= T.updated_at THEN
  UPDATE SET
    order_date = S.order_date,
    customer_token = COALESCE(S.customer_token, T.customer_token),
    order_status = S.order_status,
    order_total_usd = S.order_total_usd,
    items_total_usd = S.items_total_usd,
    item_count = S.item_count,
    reconciliation_status = S.reconciliation_status,
    updated_at = S.updated_at,
    run_id = @run_id
WHEN NOT MATCHED THEN
  INSERT (
    order_id, order_date, customer_token, order_status, order_total_usd,
    items_total_usd, item_count, reconciliation_status, updated_at, run_id
  )
  VALUES (
    S.order_id, S.order_date, S.customer_token, S.order_status, S.order_total_usd,
    S.items_total_usd, S.item_count, S.reconciliation_status, S.updated_at, @run_id
  );