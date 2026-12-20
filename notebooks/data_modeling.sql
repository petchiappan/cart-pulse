-- Databricks SQL notebook
-- Build the Silver layer and a star schema for the Sales Intelligence Agent.
-- Revenue = item price (GMV), excluding freight. All sales KPIs use delivered orders.

CREATE SCHEMA IF NOT EXISTS ecommerce_mvp.silver;
CREATE SCHEMA IF NOT EXISTS ecommerce_mvp.gold;

-- COMMAND ----------
-- 1. Silver: typed, standardized source tables

CREATE OR REPLACE TABLE ecommerce_mvp.silver.orders AS
SELECT
  TRIM(order_id) AS order_id,
  TRIM(customer_id) AS customer_id,
  LOWER(TRIM(order_status)) AS order_status,
  TRY_CAST(order_purchase_timestamp AS TIMESTAMP) AS order_purchase_timestamp,
  TRY_CAST(order_approved_at AS TIMESTAMP) AS order_approved_at,
  TRY_CAST(order_delivered_carrier_date AS TIMESTAMP) AS order_delivered_carrier_date,
  TRY_CAST(order_delivered_customer_date AS TIMESTAMP) AS order_delivered_customer_date,
  TRY_CAST(order_estimated_delivery_date AS TIMESTAMP) AS order_estimated_delivery_date
FROM ecommerce_mvp.bronze.olist_orders_dataset
WHERE order_id IS NOT NULL;

CREATE OR REPLACE TABLE ecommerce_mvp.silver.order_items AS
SELECT
  TRIM(order_id) AS order_id,
  TRY_CAST(order_item_id AS INT) AS order_item_id,
  TRIM(product_id) AS product_id,
  TRIM(seller_id) AS seller_id,
  TRY_CAST(shipping_limit_date AS TIMESTAMP) AS shipping_limit_timestamp,
  TRY_CAST(price AS DECIMAL(18,2)) AS item_revenue,
  TRY_CAST(freight_value AS DECIMAL(18,2)) AS freight_amount
FROM ecommerce_mvp.bronze.olist_order_items_dataset
WHERE order_id IS NOT NULL
  AND order_item_id IS NOT NULL;

CREATE OR REPLACE TABLE ecommerce_mvp.silver.customers AS
SELECT
  TRIM(customer_id) AS customer_id,
  TRIM(customer_unique_id) AS customer_unique_id,
  TRY_CAST(customer_zip_code_prefix AS INT) AS customer_zip_code_prefix,
  INITCAP(TRIM(customer_city)) AS customer_city,
  UPPER(TRIM(customer_state)) AS customer_state
FROM ecommerce_mvp.bronze.olist_customers_dataset
WHERE customer_id IS NOT NULL;

CREATE OR REPLACE TABLE ecommerce_mvp.silver.products AS
SELECT
  TRIM(product_id) AS product_id,
  NULLIF(TRIM(product_category_name), '') AS product_category_name,
  TRY_CAST(product_name_lenght AS INT) AS product_name_length,
  TRY_CAST(product_description_lenght AS INT) AS product_description_length,
  TRY_CAST(product_photos_qty AS INT) AS product_photos_qty,
  TRY_CAST(product_weight_g AS INT) AS product_weight_g,
  TRY_CAST(product_length_cm AS INT) AS product_length_cm,
  TRY_CAST(product_height_cm AS INT) AS product_height_cm,
  TRY_CAST(product_width_cm AS INT) AS product_width_cm
FROM ecommerce_mvp.bronze.olist_products_dataset
WHERE product_id IS NOT NULL;

CREATE OR REPLACE TABLE ecommerce_mvp.silver.sellers AS
SELECT
  TRIM(seller_id) AS seller_id,
  TRY_CAST(seller_zip_code_prefix AS INT) AS seller_zip_code_prefix,
  INITCAP(TRIM(seller_city)) AS seller_city,
  UPPER(TRIM(seller_state)) AS seller_state
FROM ecommerce_mvp.bronze.olist_sellers_dataset
WHERE seller_id IS NOT NULL;

-- COMMAND ----------
-- 2. Gold dimensions. customer_id is an order-level customer key; customer_unique_id
-- identifies the repeat buyer across orders.

CREATE OR REPLACE TABLE ecommerce_mvp.gold.dim_customer AS
SELECT
  customer_id,
  customer_unique_id,
  customer_zip_code_prefix,
  customer_city,
  customer_state
FROM ecommerce_mvp.silver.customers;

CREATE OR REPLACE TABLE ecommerce_mvp.gold.dim_product AS
SELECT
  product_id,
  product_category_name,
  product_name_length,
  product_description_length,
  product_photos_qty,
  product_weight_g,
  product_length_cm,
  product_height_cm,
  product_width_cm
FROM ecommerce_mvp.silver.products;

CREATE OR REPLACE TABLE ecommerce_mvp.gold.dim_seller AS
SELECT
  seller_id,
  seller_zip_code_prefix,
  seller_city,
  seller_state
FROM ecommerce_mvp.silver.sellers;

CREATE OR REPLACE TABLE ecommerce_mvp.gold.dim_date AS
WITH date_bounds AS (
  SELECT
    MIN(CAST(order_purchase_timestamp AS DATE)) AS first_date,
    MAX(CAST(order_purchase_timestamp AS DATE)) AS last_date
  FROM ecommerce_mvp.silver.orders
  WHERE order_purchase_timestamp IS NOT NULL
)
SELECT
  date_day,
  YEAR(date_day) AS calendar_year,
  QUARTER(date_day) AS calendar_quarter,
  MONTH(date_day) AS month_number,
  DATE_FORMAT(date_day, 'MMMM') AS month_name,
  DATE_TRUNC('MONTH', date_day) AS month_start_date,
  WEEKOFYEAR(date_day) AS week_of_year,
  DAYOFWEEK(date_day) AS day_of_week_number,
  DATE_FORMAT(date_day, 'EEEE') AS day_name
FROM date_bounds
LATERAL VIEW EXPLODE(SEQUENCE(first_date, last_date, INTERVAL 1 DAY)) AS date_day;

-- COMMAND ----------
-- 3. Gold fact. The grain is one order item (order_id + order_item_id).
-- Only delivered orders are included so every KPI has the same fulfillment scope.

CREATE OR REPLACE TABLE ecommerce_mvp.gold.fact_sales AS
SELECT
  oi.order_id,
  oi.order_item_id,
  CAST(o.order_purchase_timestamp AS DATE) AS order_date,
  o.customer_id,
  c.customer_unique_id,
  oi.product_id,
  oi.seller_id,
  oi.item_revenue AS revenue,
  oi.freight_amount,
  oi.item_revenue + oi.freight_amount AS total_charge_amount,
  o.order_purchase_timestamp,
  o.order_delivered_customer_date
FROM ecommerce_mvp.silver.orders AS o
INNER JOIN ecommerce_mvp.silver.order_items AS oi
  ON o.order_id = oi.order_id
LEFT JOIN ecommerce_mvp.gold.dim_customer AS c
  ON o.customer_id = c.customer_id
WHERE o.order_status = 'delivered';

COMMENT ON TABLE ecommerce_mvp.gold.fact_sales IS
  'Delivered Olist sales at order-item grain. revenue is item GMV and excludes freight.';

-- COMMAND ----------
-- 4. KPI calculation. AOV is revenue divided by distinct delivered orders,
-- never average line-item revenue.

CREATE OR REPLACE VIEW ecommerce_mvp.gold.sales_kpis AS
SELECT
  order_date,
  SUM(revenue) AS revenue,
  COUNT(DISTINCT order_id) AS order_count,
  COUNT(*) AS units_sold,
  SUM(revenue) / NULLIF(COUNT(DISTINCT order_id), 0) AS average_order_value
FROM ecommerce_mvp.gold.fact_sales
GROUP BY order_date;

-- COMMAND ----------
-- 5. Validation. Every row must report PASS before publishing the model or
-- certifying downstream metrics. Expected values are independently calculated
-- from the Silver order and order-item tables.

WITH expected AS (
  SELECT
    SUM(oi.item_revenue) AS revenue,
    COUNT(DISTINCT o.order_id) AS order_count,
    COUNT(*) AS units_sold,
    SUM(oi.item_revenue) / NULLIF(COUNT(DISTINCT o.order_id), 0) AS average_order_value
  FROM ecommerce_mvp.silver.orders AS o
  INNER JOIN ecommerce_mvp.silver.order_items AS oi
    ON o.order_id = oi.order_id
  WHERE o.order_status = 'delivered'
),
actual AS (
  SELECT
    SUM(revenue) AS revenue,
    COUNT(DISTINCT order_id) AS order_count,
    COUNT(*) AS units_sold,
    SUM(revenue) / NULLIF(COUNT(DISTINCT order_id), 0) AS average_order_value
  FROM ecommerce_mvp.gold.fact_sales
),
checks AS (
  SELECT 'revenue' AS metric, CAST(e.revenue AS DECIMAL(20,2)) AS expected_value,
         CAST(a.revenue AS DECIMAL(20,2)) AS actual_value
  FROM expected e CROSS JOIN actual a
  UNION ALL
  SELECT 'order_count', e.order_count, a.order_count FROM expected e CROSS JOIN actual a
  UNION ALL
  SELECT 'units_sold', e.units_sold, a.units_sold FROM expected e CROSS JOIN actual a
  UNION ALL
  SELECT 'average_order_value', CAST(e.average_order_value AS DECIMAL(20,2)),
         CAST(a.average_order_value AS DECIMAL(20,2)) FROM expected e CROSS JOIN actual a
)
SELECT metric, expected_value, actual_value,
       CASE WHEN expected_value = actual_value THEN 'PASS' ELSE 'FAIL' END AS status
FROM checks
ORDER BY metric;

-- Grain and referential-integrity checks (both should return zero problem rows).
SELECT
  COUNT(*) AS fact_rows,
  COUNT(DISTINCT CONCAT(f.order_id, ':', CAST(f.order_item_id AS STRING))) AS distinct_fact_keys,
  COUNT(*) - COUNT(DISTINCT CONCAT(f.order_id, ':', CAST(f.order_item_id AS STRING))) AS duplicate_fact_keys,
  SUM(CASE WHEN c.customer_id IS NULL THEN 1 ELSE 0 END) AS missing_customer_dimension_rows,
  SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END) AS missing_product_dimension_rows,
  SUM(CASE WHEN s.seller_id IS NULL THEN 1 ELSE 0 END) AS missing_seller_dimension_rows
FROM ecommerce_mvp.gold.fact_sales AS f
LEFT JOIN ecommerce_mvp.gold.dim_customer AS c ON f.customer_id = c.customer_id
LEFT JOIN ecommerce_mvp.gold.dim_product AS p ON f.product_id = p.product_id
LEFT JOIN ecommerce_mvp.gold.dim_seller AS s ON f.seller_id = s.seller_id;
