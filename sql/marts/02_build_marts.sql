-- Mart 1: Daily completed-order count and USD revenue by region
CREATE OR REPLACE TABLE `ecom-de-l3-2612281039.marts.mart_daily_sales_by_region` (
  order_date DATE OPTIONS(description="UTC business date"),
  region STRING OPTIONS(description="Customer geographic region at order time"),
  completed_order_count INT64 OPTIONS(description="Count of completed orders"),
  total_revenue_usd FLOAT64 OPTIONS(description="Sum of completed order totals in USD"),
  avg_order_value_usd FLOAT64 OPTIONS(description="Average completed order value in USD"),
  refreshed_at TIMESTAMP OPTIONS(description="Mart rebuild timestamp")
)
PARTITION BY order_date
CLUSTER BY region
OPTIONS(
  description="Mart 1: Daily completed-order count and USD revenue by region",
  labels=[("owner", "finance-data"), ("classification", "internal")]
) AS
SELECT
  order_date,
  COALESCE(customer_region_at_order, 'UNKNOWN') AS region,
  COUNT(DISTINCT order_id) AS completed_order_count,
  ROUND(SUM(order_total_usd), 2) AS total_revenue_usd,
  ROUND(AVG(order_total_usd), 2) AS avg_order_value_usd,
  CURRENT_TIMESTAMP() AS refreshed_at
FROM `ecom-de-l3-2612281039.curated.fact_orders`
WHERE order_status = 'completed'
GROUP BY order_date, region;

-- Mart 2: Customers with more than five orders in the last 30 days, relative to run_date
CREATE OR REPLACE TABLE `ecom-de-l3-2612281039.marts.mart_frequent_customers_30d` (
  as_of_date DATE OPTIONS(description="Reference run date for 30-day window"),
  customer_token STRING OPTIONS(description="Tokenized customer identifier"),
  order_count_30d INT64 OPTIONS(description="Non-cancelled orders in the trailing 30 days"),
  total_spend_usd_30d FLOAT64 OPTIONS(description="Trailing 30-day USD spend"),
  last_order_date DATE OPTIONS(description="Most recent order date in window")
)
CLUSTER BY customer_token
OPTIONS(
  description="Mart 2: Customers with >5 orders in trailing 30 days relative to run date",
  labels=[("owner", "analytics-team"), ("classification", "internal")]
) AS
SELECT
  @run_date AS as_of_date,
  customer_token,
  COUNT(DISTINCT order_id) AS order_count_30d,
  ROUND(SUM(order_total_usd), 2) AS total_spend_usd_30d,
  MAX(order_date) AS last_order_date
FROM `ecom-de-l3-2612281039.curated.fact_orders`
WHERE order_status != 'cancelled'
  AND order_date BETWEEN DATE_SUB(@run_date, INTERVAL 29 DAY) AND @run_date
GROUP BY customer_token
HAVING COUNT(DISTINCT order_id) > 5;

-- Mart 3: Daily revenue growth compared with previous day, continuous calendar spine for zero-order days
CREATE OR REPLACE TABLE `ecom-de-l3-2612281039.marts.mart_daily_revenue_growth` (
  order_date DATE OPTIONS(description="Calendar date"),
  daily_revenue_usd FLOAT64 OPTIONS(description="Completed USD revenue on date (0.0 when no orders)"),
  prev_day_revenue_usd FLOAT64 OPTIONS(description="Completed USD revenue on immediately preceding calendar day"),
  revenue_diff_usd FLOAT64 OPTIONS(description="Absolute day-over-day change in USD"),
  dod_growth_pct FLOAT64 OPTIONS(description="Day-over-day percentage growth (NULL when prior day was 0)")
)
PARTITION BY order_date
OPTIONS(
  description="Mart 3: Day-over-day USD revenue growth using continuous date spine",
  labels=[("owner", "finance-data"), ("classification", "internal")]
) AS
WITH bounds AS (
  SELECT
    COALESCE(MIN(order_date), @run_date) AS min_dt,
    COALESCE(MAX(order_date), @run_date) AS max_dt
  FROM `ecom-de-l3-2612281039.curated.fact_orders`
),
calendar AS (
  SELECT d AS order_date
  FROM bounds, UNNEST(GENERATE_DATE_ARRAY(min_dt, max_dt)) AS d
),
daily_rev AS (
  SELECT
    order_date,
    ROUND(SUM(order_total_usd), 2) AS daily_revenue_usd
  FROM `ecom-de-l3-2612281039.curated.fact_orders`
  WHERE order_status = 'completed'
  GROUP BY order_date
),
joined AS (
  SELECT
    c.order_date,
    COALESCE(r.daily_revenue_usd, 0.0) AS daily_revenue_usd,
    LAG(COALESCE(r.daily_revenue_usd, 0.0)) OVER (ORDER BY c.order_date) AS prev_day_revenue_usd
  FROM calendar c
  LEFT JOIN daily_rev r ON c.order_date = r.order_date
)
SELECT
  order_date,
  daily_revenue_usd,
  prev_day_revenue_usd,
  ROUND(daily_revenue_usd - prev_day_revenue_usd, 2) AS revenue_diff_usd,
  ROUND(SAFE_DIVIDE(daily_revenue_usd - prev_day_revenue_usd, NULLIF(prev_day_revenue_usd, 0.0)) * 100.0, 2) AS dod_growth_pct
FROM joined;

-- Mart 4: Top 10 products by revenue per month, with ties handled via RANK()
CREATE OR REPLACE TABLE `ecom-de-l3-2612281039.marts.mart_top_products_monthly` (
  revenue_month DATE OPTIONS(description="First day of calendar month"),
  revenue_rank INT64 OPTIONS(description="Competition rank (ties share rank and are preserved)"),
  product_id STRING OPTIONS(description="Product identifier"),
  product_name STRING OPTIONS(description="Current product name"),
  category STRING OPTIONS(description="Current product category"),
  units_sold INT64 OPTIONS(description="Total completed units sold"),
  total_revenue_usd FLOAT64 OPTIONS(description="Total completed line revenue in USD")
)
PARTITION BY revenue_month
CLUSTER BY category, product_id
OPTIONS(
  description="Mart 4: Top 10 products by completed USD revenue per month with ties preserved",
  labels=[("owner", "analytics-team"), ("classification", "internal")]
) AS
WITH monthly_prod AS (
  SELECT
    DATE_TRUNC(o.order_date, MONTH) AS revenue_month,
    i.product_id,
    COALESCE(p.product_name, i.product_id) AS product_name,
    COALESCE(p.category, i.category, 'Unknown') AS category,
    SUM(i.quantity) AS units_sold,
    ROUND(SUM(i.line_total_usd), 2) AS total_revenue_usd
  FROM `ecom-de-l3-2612281039.curated.fact_order_items` i
  JOIN `ecom-de-l3-2612281039.curated.fact_orders` o
    ON i.order_id = o.order_id
  LEFT JOIN `ecom-de-l3-2612281039.curated.dim_product` p
    ON i.product_id = p.product_id AND p.is_current = TRUE
  WHERE o.order_status = 'completed'
  GROUP BY revenue_month, i.product_id, product_name, category
)
SELECT
  revenue_month,
  RANK() OVER (PARTITION BY revenue_month ORDER BY total_revenue_usd DESC) AS revenue_rank,
  product_id,
  product_name,
  category,
  units_sold,
  total_revenue_usd
FROM monthly_prod
QUALIFY revenue_rank <= 10;

-- Mart 5: Reconciliation exceptions outside the 6-hour arrival grace window
CREATE OR REPLACE TABLE `ecom-de-l3-2612281039.marts.mart_reconciliation_exceptions` (
  order_id STRING OPTIONS(description="Order identifier"),
  order_date DATE OPTIONS(description="Business date"),
  customer_token STRING OPTIONS(description="Tokenized customer identifier"),
  order_status STRING OPTIONS(description="Order status"),
  reconciliation_status STRING OPTIONS(description="mismatch, items pending, or order pending"),
  order_total_usd FLOAT64 OPTIONS(description="Order header USD total"),
  items_total_usd FLOAT64 OPTIONS(description="Line items USD total"),
  discrepancy_usd FLOAT64 OPTIONS(description="Signed difference (order_total_usd - items_total_usd)"),
  updated_at TIMESTAMP OPTIONS(description="Last record mutation timestamp")
)
PARTITION BY order_date
CLUSTER BY reconciliation_status
OPTIONS(
  description="Mart 5: Unreconciled orders/items past the 6-hour arrival grace window",
  labels=[("owner", "finance-data"), ("classification", "internal")]
) AS
SELECT
  order_id,
  order_date,
  customer_token,
  order_status,
  reconciliation_status,
  order_total_usd,
  items_total_usd,
  ROUND(COALESCE(order_total_usd, 0.0) - COALESCE(items_total_usd, 0.0), 2) AS discrepancy_usd,
  updated_at
FROM `ecom-de-l3-2612281039.curated.order_reconciliation`
WHERE reconciliation_status != 'matched'
  AND TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), updated_at, HOUR) >= 6;

-- Mart 6: Monthly revenue by point-in-time customer region alongside current customer region
CREATE OR REPLACE TABLE `ecom-de-l3-2612281039.marts.mart_monthly_revenue_region_comparison` (
  revenue_month DATE OPTIONS(description="First day of calendar month"),
  region STRING OPTIONS(description="Customer geographic region"),
  point_in_time_revenue_usd FLOAT64 OPTIONS(description="Completed USD revenue attributed to customer region at order time"),
  current_region_revenue_usd FLOAT64 OPTIONS(description="Completed USD revenue attributed to customer's latest region"),
  revenue_shift_usd FLOAT64 OPTIONS(description="Difference (current_region_revenue_usd - point_in_time_revenue_usd)")
)
PARTITION BY revenue_month
CLUSTER BY region
OPTIONS(
  description="Mart 6: Monthly USD revenue comparing point-in-time order region vs current customer region",
  labels=[("owner", "finance-data"), ("classification", "internal")]
) AS
WITH pit_rev AS (
  SELECT
    DATE_TRUNC(o.order_date, MONTH) AS revenue_month,
    COALESCE(d_pit.region, o.customer_region_at_order, 'UNKNOWN') AS region,
    ROUND(SUM(o.order_total_usd), 2) AS point_in_time_revenue_usd
  FROM `ecom-de-l3-2612281039.curated.fact_orders` o
  LEFT JOIN `ecom-de-l3-2612281039.curated.dim_customer` d_pit
    ON o.customer_token = d_pit.customer_token
    AND o.created_at >= d_pit.effective_from
    AND o.created_at < d_pit.effective_to
  WHERE o.order_status = 'completed'
  GROUP BY revenue_month, region
),
cur_rev AS (
  SELECT
    DATE_TRUNC(o.order_date, MONTH) AS revenue_month,
    COALESCE(d_cur.region, 'UNKNOWN') AS region,
    ROUND(SUM(o.order_total_usd), 2) AS current_region_revenue_usd
  FROM `ecom-de-l3-2612281039.curated.fact_orders` o
  LEFT JOIN `ecom-de-l3-2612281039.curated.dim_customer` d_cur
    ON o.customer_token = d_cur.customer_token
    AND d_cur.is_current = TRUE
  WHERE o.order_status = 'completed'
  GROUP BY revenue_month, region
)
SELECT
  COALESCE(p.revenue_month, c.revenue_month) AS revenue_month,
  COALESCE(p.region, c.region) AS region,
  COALESCE(p.point_in_time_revenue_usd, 0.0) AS point_in_time_revenue_usd,
  COALESCE(c.current_region_revenue_usd, 0.0) AS current_region_revenue_usd,
  ROUND(COALESCE(c.current_region_revenue_usd, 0.0) - COALESCE(p.point_in_time_revenue_usd, 0.0), 2) AS revenue_shift_usd
FROM pit_rev p
FULL OUTER JOIN cur_rev c
  ON p.revenue_month = c.revenue_month AND p.region = c.region;

-- Mart 7: 30-day rolling repeat-purchase rate by customer segment
CREATE OR REPLACE TABLE `ecom-de-l3-2612281039.marts.mart_rolling_30d_repeat_rate` (
  as_of_date DATE OPTIONS(description="Trailing 30-day window end date"),
  segment STRING OPTIONS(description="Customer segment"),
  active_customers_30d INT64 OPTIONS(description="Customers with >=1 completed order in [as_of_date-29d, as_of_date]"),
  repeat_customers_30d INT64 OPTIONS(description="Customers with >=2 completed orders in [as_of_date-29d, as_of_date]"),
  repeat_purchase_rate FLOAT64 OPTIONS(description="Ratio of repeat customers to active customers")
)
PARTITION BY as_of_date
CLUSTER BY segment
OPTIONS(
  description="Mart 7: 30-day rolling repeat-purchase rate by customer segment",
  labels=[("owner", "analytics-team"), ("classification", "internal")]
) AS
WITH bounds AS (
  SELECT
    COALESCE(MIN(order_date), @run_date) AS min_dt,
    COALESCE(MAX(order_date), @run_date) AS max_dt
  FROM `ecom-de-l3-2612281039.curated.fact_orders`
  WHERE order_status = 'completed'
),
dates AS (
  SELECT d AS as_of_date
  FROM bounds, UNNEST(GENERATE_DATE_ARRAY(min_dt, max_dt)) AS d
),
cust_window_orders AS (
  SELECT
    d.as_of_date,
    COALESCE(o.customer_segment_at_order, 'unknown') AS segment,
    o.customer_token,
    COUNT(DISTINCT o.order_id) AS orders_in_window
  FROM dates d
  JOIN `ecom-de-l3-2612281039.curated.fact_orders` o
    ON o.order_status = 'completed'
    AND o.order_date BETWEEN DATE_SUB(d.as_of_date, INTERVAL 29 DAY) AND d.as_of_date
  GROUP BY d.as_of_date, segment, o.customer_token
)
SELECT
  as_of_date,
  segment,
  COUNT(DISTINCT customer_token) AS active_customers_30d,
  COUNT(DISTINCT IF(orders_in_window >= 2, customer_token, NULL)) AS repeat_customers_30d,
  ROUND(SAFE_DIVIDE(COUNT(DISTINCT IF(orders_in_window >= 2, customer_token, NULL)), COUNT(DISTINCT customer_token)), 4) AS repeat_purchase_rate
FROM cust_window_orders
GROUP BY as_of_date, segment;

-- Mart 8: Marketing audience view containing only currently consented customers with zero raw PII
CREATE OR REPLACE VIEW `ecom-de-l3-2612281039.marts.vw_marketing_audience` (
  customer_token OPTIONS(description="Tokenized customer identifier"),
  region OPTIONS(description="Current customer region"),
  segment OPTIONS(description="Current customer segment"),
  loyalty_tier OPTIONS(description="Current customer loyalty tier"),
  effective_from OPTIONS(description="Timestamp when current profile/consent became active")
)
OPTIONS(
  description="Mart 8: Consented marketing audience view with zero raw PII",
  labels=[("owner", "marketing-ops"), ("classification", "internal")]
) AS
SELECT
  customer_token,
  region,
  segment,
  loyalty_tier,
  effective_from
FROM `ecom-de-l3-2612281039.curated.dim_customer`
WHERE is_current = TRUE
  AND marketing_consent = 'Y'
  AND is_deleted = FALSE;

-- Operational Hourly View (converges with mart_daily_sales_by_region once day is FINAL)
CREATE OR REPLACE VIEW `ecom-de-l3-2612281039.marts.vw_ops_hourly_orders` (
  order_date OPTIONS(description="UTC order date"),
  order_hour_utc OPTIONS(description="UTC hour of order creation (0-23)"),
  region OPTIONS(description="Customer geographic region"),
  order_status OPTIONS(description="Order lifecycle status"),
  order_count OPTIONS(description="Order count"),
  revenue_usd OPTIONS(description="Order total in USD")
)
OPTIONS(
  description="Hourly operational order status view by region",
  labels=[("owner", "operations-team"), ("classification", "internal")]
) AS
SELECT
  order_date,
  EXTRACT(HOUR FROM created_at) AS order_hour_utc,
  COALESCE(customer_region_at_order, 'UNKNOWN') AS region,
  order_status,
  COUNT(DISTINCT order_id) AS order_count,
  ROUND(SUM(order_total_usd), 2) AS revenue_usd
FROM `ecom-de-l3-2612281039.curated.fact_orders`
GROUP BY order_date, order_hour_utc, region, order_status;