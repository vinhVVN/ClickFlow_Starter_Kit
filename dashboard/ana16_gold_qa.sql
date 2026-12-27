-- Read-only acceptance checks for Superset SQL Lab. Run each statement separately.

SELECT p.run_id, p.published_at, count(*) AS days, sum(f.viewed_pairs) AS views_total, sum(f.cart_after_view_pairs) AS carts_total, sum(f.purchased_after_cart_pairs) AS bought_total
FROM gold.publish_state p
JOIN gold.v_funnel_daily f ON p.run_id=f.run_id
WHERE p.stream_name='business'
GROUP BY p.run_id, p.published_at;

SELECT source_id, event_date, sum(event_count) AS events,sum(missing_session_events) AS missing
FROM gold.v_hourly_behavior
WHERE event_date=DATE '2020-02-02' AND source_id='cosmetics'
GROUP BY source_id,event_date;

SELECT f.category_code AS category, sum(viewed_pairs) AS viewed, sum(cart_after_view_pairs) AS cart_view, sum(purchased_after_cart_pairs) AS bought, sum(c.cart_pairs) AS cart_count,sum(c.abandoned_pairs) AS abandon
FROM gold.v_funnel_by_category f
JOIN gold.v_cart_abandonment c ON f.run_id=c.run_id AND f.session_date=c.session_date AND f.source_id=c.source_id AND f.category_code=c.category_code
WHERE f.session_date=DATE '2020-02-02' AND f.source_id='cosmetics'
GROUP BY f.category_code
ORDER BY viewed DESC;
