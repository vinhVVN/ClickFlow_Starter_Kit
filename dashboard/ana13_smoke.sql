-- Run one statement at a time through Spark Thrift in Superset SQL Lab.
SHOW TABLES IN gold;

SELECT run_id, source_id, session_date, viewed_pairs, cart_after_view_pairs,
       purchased_after_cart_pairs, conversion_rate
FROM gold.v_funnel_daily
ORDER BY session_date DESC, source_id
LIMIT 10;

-- Compare the published pointer with each view. An empty view needs investigation.
WITH active AS (
    SELECT COUNT(*) AS pointers, MAX(run_id) AS published
    FROM gold.publish_state WHERE stream_name = 'business'
), checks AS (
    SELECT 'funnel_daily' AS dataset, COUNT(*) AS n, COUNT(run_id) AS tagged,
           MIN(run_id) AS first_id, MAX(run_id) AS last_id FROM gold.v_funnel_daily
    UNION ALL
    SELECT 'funnel_by_category' AS dataset, COUNT(*) AS n, COUNT(run_id) AS tagged,
           MIN(run_id) AS first_id, MAX(run_id) AS last_id FROM gold.v_funnel_by_category
    UNION ALL
    SELECT 'cart_abandonment' AS dataset, COUNT(*) AS n, COUNT(run_id) AS tagged,
           MIN(run_id) AS first_id, MAX(run_id) AS last_id FROM gold.v_cart_abandonment
    UNION ALL
    SELECT 'product_performance' AS dataset, COUNT(*) AS n, COUNT(run_id) AS tagged,
           MIN(run_id) AS first_id, MAX(run_id) AS last_id FROM gold.v_product_performance
    UNION ALL
    SELECT 'customer_journey' AS dataset, COUNT(*) AS n, COUNT(run_id) AS tagged,
           MIN(run_id) AS first_id, MAX(run_id) AS last_id FROM gold.v_customer_journey
    UNION ALL
    SELECT 'hourly_behavior' AS dataset, COUNT(*) AS n, COUNT(run_id) AS tagged,
           MIN(run_id) AS first_id, MAX(run_id) AS last_id FROM gold.v_hourly_behavior
)
SELECT dataset, n, published, first_id, last_id,
       CASE WHEN pointers <> 1 OR published IS NULL THEN 'CHECK_POINTER'
            WHEN n = 0 THEN 'EMPTY'
            WHEN tagged = n AND first_id = published AND last_id = published THEN 'OK'
            ELSE 'MISMATCH' END AS result
FROM checks CROSS JOIN active
ORDER BY dataset;
