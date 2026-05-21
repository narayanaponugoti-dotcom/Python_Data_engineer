-- ============================================================
-- athena_queries.sql
-- Amazon Athena — Gold Layer Analytics Queries
-- Database: ecommerce_analytics
-- Run these in: AWS Console → Athena → Query Editor
-- ============================================================


-- ────────────────────────────────────────────────────────────
-- QUERY 1: Hourly Revenue by Category (Last 24 Hours)
-- ────────────────────────────────────────────────────────────
SELECT
    hour_window,
    category,
    total_orders,
    total_revenue,
    avg_order_value
FROM ecommerce_analytics.gold_hourly_revenue
WHERE hour_window >= current_timestamp - interval '24' hour
ORDER BY hour_window DESC, total_revenue DESC;


-- ────────────────────────────────────────────────────────────
-- QUERY 2: Top 10 Products by Revenue
-- ────────────────────────────────────────────────────────────
SELECT
    product,
    category,
    total_orders,
    total_revenue,
    total_units_sold,
    avg_unit_price
FROM ecommerce_analytics.gold_product_summary
ORDER BY total_revenue DESC
LIMIT 10;


-- ────────────────────────────────────────────────────────────
-- QUERY 3: City-wise Revenue Leaderboard
-- ────────────────────────────────────────────────────────────
SELECT
    city,
    SUM(order_count)   AS total_orders,
    SUM(city_revenue)  AS total_revenue,
    AVG(avg_order_value) AS avg_order_value
FROM ecommerce_analytics.gold_city_summary
GROUP BY city
ORDER BY total_revenue DESC;


-- ────────────────────────────────────────────────────────────
-- QUERY 4: Order Status Distribution
-- ────────────────────────────────────────────────────────────
SELECT
    city,
    status,
    order_count,
    city_revenue
FROM ecommerce_analytics.gold_city_summary
ORDER BY city, order_count DESC;


-- ────────────────────────────────────────────────────────────
-- QUERY 5: Payment Method Popularity
-- ────────────────────────────────────────────────────────────
SELECT
    payment_method,
    total_transactions,
    total_value,
    avg_transaction_value,
    ROUND(
        100.0 * total_transactions / SUM(total_transactions) OVER (), 2
    ) AS pct_share
FROM ecommerce_analytics.gold_payment_summary
ORDER BY total_transactions DESC;


-- ────────────────────────────────────────────────────────────
-- QUERY 6: Silver Layer — Data Quality Check
-- (Run against silver table to spot anomalies)
-- ────────────────────────────────────────────────────────────
SELECT
    status,
    COUNT(*)                        AS record_count,
    ROUND(AVG(total_amount), 2)     AS avg_amount,
    ROUND(SUM(total_amount), 2)     AS total_revenue,
    COUNT(DISTINCT user_id)         AS unique_users,
    COUNT(DISTINCT product)         AS unique_products
FROM ecommerce_analytics.silver_orders
GROUP BY status
ORDER BY record_count DESC;


-- ────────────────────────────────────────────────────────────
-- QUERY 7: Revenue Trend — Last 7 Days (Day-over-Day)
-- ────────────────────────────────────────────────────────────
SELECT
    DATE(hour_window)           AS order_date,
    SUM(total_orders)           AS daily_orders,
    ROUND(SUM(total_revenue), 2) AS daily_revenue
FROM ecommerce_analytics.gold_hourly_revenue
WHERE hour_window >= current_timestamp - interval '7' day
GROUP BY DATE(hour_window)
ORDER BY order_date DESC;


-- ────────────────────────────────────────────────────────────
-- QUERY 8: Category Revenue Share (%)
-- ────────────────────────────────────────────────────────────
SELECT
    category,
    ROUND(SUM(total_revenue), 2)   AS category_revenue,
    ROUND(
        100.0 * SUM(total_revenue) /
        SUM(SUM(total_revenue)) OVER (), 2
    )                               AS revenue_pct
FROM ecommerce_analytics.gold_hourly_revenue
GROUP BY category
ORDER BY category_revenue DESC;
