
-- =====================================================
-- 03_create_raw_tables.sql
-- Bronze / Raw layer: preserve source values as TEXT
-- =====================================================

CREATE SCHEMA IF NOT EXISTS raw;

-- 1. Customers
CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id TEXT PRIMARY KEY,
    customer_unique_id TEXT,
    customer_zip_code_prefix TEXT,
    customer_city TEXT,
    customer_state TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- 2. Geolocation
-- This source has no unique ID. Use a row hash to identify
-- exact duplicate source rows during repeat ingestion.
CREATE TABLE IF NOT EXISTS raw.geolocation (
    source_row_hash TEXT PRIMARY KEY,
    geolocation_zip_code_prefix TEXT,
    geolocation_lat TEXT,
    geolocation_lng TEXT,
    geolocation_city TEXT,
    geolocation_state TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- 3. Orders
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT,
    order_status TEXT,
    order_purchase_timestamp TEXT,
    order_approved_at TEXT,
    order_delivered_carrier_date TEXT,
    order_delivered_customer_date TEXT,
    order_estimated_delivery_date TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- 4. Order items
CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id TEXT,
    order_item_id TEXT,
    product_id TEXT,
    seller_id TEXT,
    shipping_limit_date TEXT,
    price TEXT,
    freight_value TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id, order_item_id)
);

-- 5. Order payments
CREATE TABLE IF NOT EXISTS raw.order_payments (
    order_id TEXT,
    payment_sequential TEXT,
    payment_type TEXT,
    payment_installments TEXT,
    payment_value TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id, payment_sequential)
);

-- 6. Order reviews
CREATE TABLE IF NOT EXISTS raw.order_reviews (
    review_id TEXT PRIMARY KEY,
    order_id TEXT,
    review_score TEXT,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TEXT,
    review_answer_timestamp TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- 7. Products
CREATE TABLE IF NOT EXISTS raw.products (
    product_id TEXT PRIMARY KEY,
    product_category_name TEXT,
    product_name_lenght TEXT,
    product_description_lenght TEXT,
    product_photos_qty TEXT,
    product_weight_g TEXT,
    product_length_cm TEXT,
    product_height_cm TEXT,
    product_width_cm TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- 8. Sellers
CREATE TABLE IF NOT EXISTS raw.sellers (
    seller_id TEXT PRIMARY KEY,
    seller_zip_code_prefix TEXT,
    seller_city TEXT,
    seller_state TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- 9. Product category translation
CREATE TABLE IF NOT EXISTS raw.product_category_translation (
    product_category_name TEXT PRIMARY KEY,
    product_category_name_english TEXT,
    run_id BIGINT REFERENCES audit.pipeline_runs(run_id),
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- Verify that all nine Raw tables exist
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'raw'
  AND table_type = 'BASE TABLE'
ORDER BY table_name;