
-- =========================================================
-- 04. SILVER LAYER
-- Rebuilds Silver only. Bronze remains unchanged.
-- =========================================================

DROP SCHEMA IF EXISTS silver CASCADE;
CREATE SCHEMA silver;

-- ---------------------------------------------------------
-- 1. Safe conversion functions
-- Invalid values return NULL instead of failing the pipeline.
-- ---------------------------------------------------------

CREATE OR REPLACE FUNCTION silver.try_numeric(p_value TEXT)
RETURNS NUMERIC
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN NULLIF(TRIM(p_value), '')::NUMERIC;
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION silver.try_integer(p_value TEXT)
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN NULLIF(TRIM(p_value), '')::INTEGER;
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION silver.try_timestamp(p_value TEXT)
RETURNS TIMESTAMP
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN NULLIF(TRIM(p_value), '')::TIMESTAMP;
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION silver.try_double(p_value TEXT)
RETURNS DOUBLE PRECISION
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN NULLIF(TRIM(p_value), '')::DOUBLE PRECISION;
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END;
$$;

-- ---------------------------------------------------------
-- 2. Central rejected records table
-- ---------------------------------------------------------

CREATE TABLE silver.rejected_records (
    rejection_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_table TEXT NOT NULL,
    record_key TEXT,
    rejection_reason TEXT NOT NULL,
    record_data JSONB,
    rejected_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- ---------------------------------------------------------
-- 3. Customers
-- Grain: one row per customer_id
-- ---------------------------------------------------------

INSERT INTO silver.rejected_records
    (source_table, record_key, rejection_reason, record_data)
SELECT
    'customers',
    customer_id,
    'Missing customer_id',
    TO_JSONB(r)
FROM raw.customers r
WHERE NULLIF(TRIM(customer_id), '') IS NULL;

CREATE TABLE silver.customers AS
SELECT DISTINCT ON (customer_id)
    TRIM(customer_id) AS customer_id,
    TRIM(customer_unique_id) AS customer_unique_id,
    TRIM(customer_zip_code_prefix) AS customer_zip_code_prefix,
    INITCAP(TRIM(customer_city)) AS customer_city,
    UPPER(TRIM(customer_state)) AS customer_state
FROM raw.customers
WHERE NULLIF(TRIM(customer_id), '') IS NOT NULL
ORDER BY customer_id, ingested_at DESC;

ALTER TABLE silver.customers
ADD PRIMARY KEY (customer_id);

-- ---------------------------------------------------------
-- 4. Sellers
-- Grain: one row per seller_id
-- ---------------------------------------------------------

INSERT INTO silver.rejected_records
    (source_table, record_key, rejection_reason, record_data)
SELECT
    'sellers',
    seller_id,
    'Missing seller_id',
    TO_JSONB(r)
FROM raw.sellers r
WHERE NULLIF(TRIM(seller_id), '') IS NULL;

CREATE TABLE silver.sellers AS
SELECT DISTINCT ON (seller_id)
    TRIM(seller_id) AS seller_id,
    TRIM(seller_zip_code_prefix) AS seller_zip_code_prefix,
    INITCAP(TRIM(seller_city)) AS seller_city,
    UPPER(TRIM(seller_state)) AS seller_state
FROM raw.sellers
WHERE NULLIF(TRIM(seller_id), '') IS NOT NULL
ORDER BY seller_id, ingested_at DESC;

ALTER TABLE silver.sellers
ADD PRIMARY KEY (seller_id);

-- ---------------------------------------------------------
-- 5. Products
-- Grain: one row per product_id
-- ---------------------------------------------------------

INSERT INTO silver.rejected_records
    (source_table, record_key, rejection_reason, record_data)
SELECT
    'products',
    product_id,
    'Missing product_id',
    TO_JSONB(r)
FROM raw.products r
WHERE NULLIF(TRIM(product_id), '') IS NULL;

CREATE TABLE silver.products AS
SELECT DISTINCT ON (product_id)
    TRIM(product_id) AS product_id,
    NULLIF(TRIM(product_category_name), '') AS product_category_name,
    silver.try_integer(product_name_lenght) AS product_name_length,
    silver.try_integer(product_description_lenght) AS product_description_length,
    silver.try_integer(product_photos_qty) AS product_photos_qty,
    silver.try_numeric(product_weight_g) AS product_weight_g,
    silver.try_numeric(product_length_cm) AS product_length_cm,
    silver.try_numeric(product_height_cm) AS product_height_cm,
    silver.try_numeric(product_width_cm) AS product_width_cm
FROM raw.products
WHERE NULLIF(TRIM(product_id), '') IS NOT NULL
ORDER BY product_id, ingested_at DESC;

ALTER TABLE silver.products
ADD PRIMARY KEY (product_id);

-- ---------------------------------------------------------
-- 6. Orders
-- Grain: one row per order_id
-- ---------------------------------------------------------

INSERT INTO silver.rejected_records
    (source_table, record_key, rejection_reason, record_data)
SELECT
    'orders',
    order_id,
    'Missing order_id or customer_id',
    TO_JSONB(r)
FROM raw.orders r
WHERE NULLIF(TRIM(order_id), '') IS NULL
   OR NULLIF(TRIM(customer_id), '') IS NULL;

CREATE TABLE silver.orders AS
SELECT DISTINCT ON (order_id)
    TRIM(order_id) AS order_id,
    TRIM(customer_id) AS customer_id,
    LOWER(TRIM(order_status)) AS order_status,
    silver.try_timestamp(order_purchase_timestamp) AS order_purchase_timestamp,
    silver.try_timestamp(order_approved_at) AS order_approved_at,
    silver.try_timestamp(order_delivered_carrier_date) AS order_delivered_carrier_date,
    silver.try_timestamp(order_delivered_customer_date) AS order_delivered_customer_date,
    silver.try_timestamp(order_estimated_delivery_date) AS order_estimated_delivery_date
FROM raw.orders
WHERE NULLIF(TRIM(order_id), '') IS NOT NULL
  AND NULLIF(TRIM(customer_id), '') IS NOT NULL
ORDER BY order_id, ingested_at DESC;

ALTER TABLE silver.orders
ADD PRIMARY KEY (order_id);

-- ---------------------------------------------------------
-- 7. Order items
-- Grain: one row per order_id + order_item_id
-- ---------------------------------------------------------

INSERT INTO silver.rejected_records
    (source_table, record_key, rejection_reason, record_data)
SELECT
    'order_items',
    order_id || ':' || order_item_id,
    'Missing order_id, order_item_id, or invalid price/freight',
    TO_JSONB(r)
FROM raw.order_items r
WHERE NULLIF(TRIM(order_id), '') IS NULL
   OR silver.try_integer(order_item_id) IS NULL
   OR silver.try_numeric(price) IS NULL
   OR silver.try_numeric(freight_value) IS NULL
   OR silver.try_numeric(price) < 0
   OR silver.try_numeric(freight_value) < 0;

CREATE TABLE silver.order_items AS
SELECT DISTINCT ON (order_id, order_item_id)
    TRIM(order_id) AS order_id,
    silver.try_integer(order_item_id) AS order_item_id,
    TRIM(product_id) AS product_id,
    TRIM(seller_id) AS seller_id,
    silver.try_timestamp(shipping_limit_date) AS shipping_limit_date,
    silver.try_numeric(price) AS price,
    silver.try_numeric(freight_value) AS freight_value
FROM raw.order_items
WHERE NULLIF(TRIM(order_id), '') IS NOT NULL
  AND silver.try_integer(order_item_id) IS NOT NULL
  AND silver.try_numeric(price) >= 0
  AND silver.try_numeric(freight_value) >= 0
ORDER BY order_id, order_item_id, ingested_at DESC;

ALTER TABLE silver.order_items
ADD PRIMARY KEY (order_id, order_item_id);

-- ---------------------------------------------------------
-- 8. Order payments
-- Grain: one row per order_id + payment_sequential
-- ---------------------------------------------------------

INSERT INTO silver.rejected_records
    (source_table, record_key, rejection_reason, record_data)
SELECT
    'order_payments',
    order_id || ':' || payment_sequential,
    'Invalid payment sequence or payment value',
    TO_JSONB(r)
FROM raw.order_payments r
WHERE NULLIF(TRIM(order_id), '') IS NULL
   OR silver.try_integer(payment_sequential) IS NULL
   OR silver.try_numeric(payment_value) IS NULL
   OR silver.try_numeric(payment_value) < 0;

CREATE TABLE silver.order_payments AS
SELECT DISTINCT ON (order_id, payment_sequential)
    TRIM(order_id) AS order_id,
    silver.try_integer(payment_sequential) AS payment_sequential,
    LOWER(TRIM(payment_type)) AS payment_type,
    silver.try_integer(payment_installments) AS payment_installments,
    silver.try_numeric(payment_value) AS payment_value
FROM raw.order_payments
WHERE NULLIF(TRIM(order_id), '') IS NOT NULL
  AND silver.try_integer(payment_sequential) IS NOT NULL
  AND silver.try_numeric(payment_value) >= 0
ORDER BY order_id, payment_sequential, ingested_at DESC;

ALTER TABLE silver.order_payments
ADD PRIMARY KEY (order_id, payment_sequential);

-- ---------------------------------------------------------
-- 9. Order reviews
-- Grain: one row per review_id
-- ---------------------------------------------------------

INSERT INTO silver.rejected_records
    (source_table, record_key, rejection_reason, record_data)
SELECT
    'order_reviews',
    review_id,
    'Missing review_id or invalid review_score',
    TO_JSONB(r)
FROM raw.order_reviews r
WHERE NULLIF(TRIM(review_id), '') IS NULL
   OR silver.try_integer(review_score) NOT BETWEEN 1 AND 5;

CREATE TABLE silver.order_reviews AS
SELECT DISTINCT ON (review_id)
    TRIM(review_id) AS review_id,
    TRIM(order_id) AS order_id,
    silver.try_integer(review_score) AS review_score,
    NULLIF(TRIM(review_comment_title), '') AS review_comment_title,
    NULLIF(TRIM(review_comment_message), '') AS review_comment_message,
    silver.try_timestamp(review_creation_date) AS review_creation_date,
    silver.try_timestamp(review_answer_timestamp) AS review_answer_timestamp
FROM raw.order_reviews
WHERE NULLIF(TRIM(review_id), '') IS NOT NULL
  AND silver.try_integer(review_score) BETWEEN 1 AND 5
ORDER BY review_id, ingested_at DESC;

ALTER TABLE silver.order_reviews
ADD PRIMARY KEY (review_id);

-- ---------------------------------------------------------
-- 10. Product category translation
-- Grain: one row per product_category_name
-- ---------------------------------------------------------

CREATE TABLE silver.product_category_translation AS
SELECT DISTINCT ON (product_category_name)
    TRIM(product_category_name) AS product_category_name,
    TRIM(product_category_name_english) AS product_category_name_english
FROM raw.product_category_translation
WHERE NULLIF(TRIM(product_category_name), '') IS NOT NULL
ORDER BY product_category_name, ingested_at DESC;

ALTER TABLE silver.product_category_translation
ADD PRIMARY KEY (product_category_name);

-- ---------------------------------------------------------
-- 11. Geolocation
-- Grain: one row per source_row_hash
-- ---------------------------------------------------------

INSERT INTO silver.rejected_records
    (source_table, record_key, rejection_reason, record_data)
SELECT
    'geolocation',
    source_row_hash,
    'Invalid or missing latitude/longitude',
    TO_JSONB(r)
FROM raw.geolocation r
WHERE silver.try_double(geolocation_lat) IS NULL
   OR silver.try_double(geolocation_lng) IS NULL
   OR silver.try_double(geolocation_lat) NOT BETWEEN -90 AND 90
   OR silver.try_double(geolocation_lng) NOT BETWEEN -180 AND 180;

CREATE TABLE silver.geolocation AS
SELECT DISTINCT ON (source_row_hash)
    source_row_hash,
    TRIM(geolocation_zip_code_prefix) AS geolocation_zip_code_prefix,
    silver.try_double(geolocation_lat) AS geolocation_lat,
    silver.try_double(geolocation_lng) AS geolocation_lng,
    INITCAP(TRIM(geolocation_city)) AS geolocation_city,
    UPPER(TRIM(geolocation_state)) AS geolocation_state
FROM raw.geolocation
WHERE silver.try_double(geolocation_lat) BETWEEN -90 AND 90
  AND silver.try_double(geolocation_lng) BETWEEN -180 AND 180
ORDER BY source_row_hash, ingested_at DESC;

ALTER TABLE silver.geolocation
ADD PRIMARY KEY (source_row_hash);

-- ---------------------------------------------------------
-- 12. Summary
-- ---------------------------------------------------------

SELECT 'customers' AS table_name, COUNT(*) AS row_count FROM silver.customers
UNION ALL
SELECT 'sellers', COUNT(*) FROM silver.sellers
UNION ALL
SELECT 'products', COUNT(*) FROM silver.products
UNION ALL
SELECT 'orders', COUNT(*) FROM silver.orders
UNION ALL
SELECT 'order_items', COUNT(*) FROM silver.order_items
UNION ALL
SELECT 'order_payments', COUNT(*) FROM silver.order_payments
UNION ALL
SELECT 'order_reviews', COUNT(*) FROM silver.order_reviews
UNION ALL
SELECT 'product_category_translation', COUNT(*) FROM silver.product_category_translation
UNION ALL
SELECT 'geolocation', COUNT(*) FROM silver.geolocation
UNION ALL
SELECT 'rejected_records', COUNT(*) FROM silver.rejected_records
ORDER BY table_name;
