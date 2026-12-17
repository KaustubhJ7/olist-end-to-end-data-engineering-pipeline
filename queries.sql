
-- =========================================================
-- 06. GOLD LAYER - BUSINESS ANALYSIS QUERIES
-- =========================================================


-- ---------------------------------------------------------
-- QUERY 1: Monthly Revenue and Order Trends
-- ---------------------------------------------------------

SELECT
    d.year,
    d.month,
    d.month_name,
    COUNT(DISTINCT f.order_id) AS total_orders,
    COUNT(*) AS total_order_items,
    ROUND(SUM(f.price), 2) AS total_revenue,
    ROUND(SUM(f.freight_value), 2) AS total_freight,
    ROUND(SUM(f.total_item_value), 2) AS total_item_value
FROM gold.fact_order_items f
JOIN gold.dim_date d
    ON f.purchase_date_key = d.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;


-- ---------------------------------------------------------
-- QUERY 2: Top 10 Product Categories by Revenue
-- ---------------------------------------------------------

SELECT
    p.product_category,
    COUNT(DISTINCT f.order_id) AS total_orders,
    COUNT(*) AS total_items_sold,
    ROUND(SUM(f.price), 2) AS total_revenue,
    ROUND(AVG(f.price), 2) AS average_item_price
FROM gold.fact_order_items f
JOIN gold.dim_products p
    ON f.product_id = p.product_id
GROUP BY p.product_category
ORDER BY total_revenue DESC
LIMIT 10;


-- ---------------------------------------------------------
-- QUERY 3: Top 10 Sellers by Revenue
-- ---------------------------------------------------------

SELECT
    s.seller_id,
    s.seller_city,
    s.seller_state,
    COUNT(DISTINCT f.order_id) AS total_orders,
    COUNT(*) AS items_sold,
    ROUND(SUM(f.price), 2) AS total_revenue
FROM gold.fact_order_items f
JOIN gold.dim_sellers s
    ON f.seller_id = s.seller_id
GROUP BY
    s.seller_id,
    s.seller_city,
    s.seller_state
ORDER BY total_revenue DESC
LIMIT 10;


-- ---------------------------------------------------------
-- QUERY 4: Payment Method Distribution
-- ---------------------------------------------------------

SELECT
    payment_type,
    COUNT(*) AS payment_transactions,
    COUNT(DISTINCT order_id) AS unique_orders,
    ROUND(SUM(payment_value), 2) AS total_payment_value,
    ROUND(AVG(payment_value), 2) AS average_payment_value
FROM silver.order_payments
GROUP BY payment_type
ORDER BY total_payment_value DESC;


-- ---------------------------------------------------------
-- QUERY 5: Delivery Performance Analysis
-- ---------------------------------------------------------

SELECT
    order_status,
    COUNT(*) AS total_orders,
    COUNT(order_delivered_customer_date) AS delivered_orders,
    ROUND(
        AVG(
            EXTRACT(
                EPOCH FROM (
                    order_delivered_customer_date -
                    order_purchase_timestamp
                )
            ) / 86400
        ) FILTER (
            WHERE order_delivered_customer_date IS NOT NULL
        ),
        2
    ) AS avg_delivery_days,
    ROUND(
        AVG(
            EXTRACT(
                EPOCH FROM (
                    order_delivered_customer_date -
                    order_estimated_delivery_date
                )
            ) / 86400
        ) FILTER (
            WHERE order_delivered_customer_date IS NOT NULL
              AND order_estimated_delivery_date IS NOT NULL
        ),
        2
    ) AS avg_days_vs_estimate
FROM silver.orders
GROUP BY order_status
ORDER BY total_orders DESC;
