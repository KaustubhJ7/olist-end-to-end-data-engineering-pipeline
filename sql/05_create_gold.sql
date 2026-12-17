
-- =========================================================
-- 05. GOLD LAYER - STAR SCHEMA
-- Rebuilds Gold only. Bronze and Silver remain unchanged.
-- =========================================================

DROP SCHEMA IF EXISTS gold CASCADE;
CREATE SCHEMA gold;

-- ---------------------------------------------------------
-- 1. Dimension: Customers
-- Grain: One row per customer_id
-- ---------------------------------------------------------

CREATE TABLE gold.dim_customers AS
SELECT
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state
FROM silver.customers;

ALTER TABLE gold.dim_customers
ADD PRIMARY KEY (customer_id);


-- ---------------------------------------------------------
-- 2. Dimension: Products
-- Grain: One row per product_id
-- ---------------------------------------------------------

CREATE TABLE gold.dim_products AS
SELECT
    p.product_id,
    p.product_category_name,
    COALESCE(t.product_category_name_english, 'Unknown')
        AS product_category,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm
FROM silver.products p
LEFT JOIN silver.product_category_translation t
    ON p.product_category_name = t.product_category_name;

ALTER TABLE gold.dim_products
ADD PRIMARY KEY (product_id);


-- ---------------------------------------------------------
-- 3. Dimension: Sellers
-- Grain: One row per seller_id
-- ---------------------------------------------------------

CREATE TABLE gold.dim_sellers AS
SELECT
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state
FROM silver.sellers;

ALTER TABLE gold.dim_sellers
ADD PRIMARY KEY (seller_id);


-- ---------------------------------------------------------
-- 4. Dimension: Date
-- Grain: One row per calendar date
-- ---------------------------------------------------------

CREATE TABLE gold.dim_date AS
WITH date_range AS (
    SELECT
        MIN(order_purchase_timestamp::DATE) AS min_date,
        MAX(order_purchase_timestamp::DATE) AS max_date
    FROM silver.orders
)
SELECT
    TO_CHAR(d::DATE, 'YYYYMMDD')::INTEGER AS date_key,
    d::DATE AS full_date,
    EXTRACT(YEAR FROM d)::INTEGER AS year,
    EXTRACT(QUARTER FROM d)::INTEGER AS quarter,
    EXTRACT(MONTH FROM d)::INTEGER AS month,
    TO_CHAR(d, 'Month') AS month_name,
    EXTRACT(DAY FROM d)::INTEGER AS day,
    EXTRACT(ISODOW FROM d)::INTEGER AS day_of_week,
    TO_CHAR(d, 'Day') AS day_name,
    CASE
        WHEN EXTRACT(ISODOW FROM d) IN (6, 7)
        THEN TRUE
        ELSE FALSE
    END AS is_weekend
FROM date_range,
LATERAL GENERATE_SERIES(
    min_date::TIMESTAMP,
    max_date::TIMESTAMP,
    INTERVAL '1 day'
) AS d;

ALTER TABLE gold.dim_date
ADD PRIMARY KEY (date_key);


-- ---------------------------------------------------------
-- 5. Fact: Order Items
-- Grain: One row per order_id + order_item_id
-- ---------------------------------------------------------

CREATE TABLE gold.fact_order_items AS
SELECT
    oi.order_id,
    oi.order_item_id,
    TO_CHAR(o.order_purchase_timestamp::DATE, 'YYYYMMDD')::INTEGER
        AS purchase_date_key,
    o.customer_id,
    oi.product_id,
    oi.seller_id,
    o.order_status,
    o.order_purchase_timestamp,
    oi.price,
    oi.freight_value,
    oi.price + oi.freight_value AS total_item_value
FROM silver.order_items oi
INNER JOIN silver.orders o
    ON oi.order_id = o.order_id
INNER JOIN silver.customers c
    ON o.customer_id = c.customer_id
INNER JOIN silver.products p
    ON oi.product_id = p.product_id
INNER JOIN silver.sellers s
    ON oi.seller_id = s.seller_id
WHERE o.order_purchase_timestamp IS NOT NULL;

ALTER TABLE gold.fact_order_items
ADD PRIMARY KEY (order_id, order_item_id);

-- ---------------------------------------------------------
-- 6. Foreign key relationships
-- ---------------------------------------------------------

ALTER TABLE gold.fact_order_items
ADD CONSTRAINT fk_fact_date
FOREIGN KEY (purchase_date_key)
REFERENCES gold.dim_date(date_key);

ALTER TABLE gold.fact_order_items
ADD CONSTRAINT fk_fact_customer
FOREIGN KEY (customer_id)
REFERENCES gold.dim_customers(customer_id);

ALTER TABLE gold.fact_order_items
ADD CONSTRAINT fk_fact_product
FOREIGN KEY (product_id)
REFERENCES gold.dim_products(product_id);

ALTER TABLE gold.fact_order_items
ADD CONSTRAINT fk_fact_seller
FOREIGN KEY (seller_id)
REFERENCES gold.dim_sellers(seller_id);


-- ---------------------------------------------------------
-- 7. Indexes for analytical queries
-- ---------------------------------------------------------

CREATE INDEX idx_fact_purchase_date
ON gold.fact_order_items(purchase_date_key);

CREATE INDEX idx_fact_customer
ON gold.fact_order_items(customer_id);

CREATE INDEX idx_fact_product
ON gold.fact_order_items(product_id);

CREATE INDEX idx_fact_seller
ON gold.fact_order_items(seller_id);


-- ---------------------------------------------------------
-- 8. Gold layer summary
-- ---------------------------------------------------------

SELECT 'dim_customers' AS table_name, COUNT(*) AS row_count
FROM gold.dim_customers

UNION ALL

SELECT 'dim_products', COUNT(*)
FROM gold.dim_products

UNION ALL

SELECT 'dim_sellers', COUNT(*)
FROM gold.dim_sellers

UNION ALL

SELECT 'dim_date', COUNT(*)
FROM gold.dim_date

UNION ALL

SELECT 'fact_order_items', COUNT(*)
FROM gold.fact_order_items

ORDER BY table_name;
