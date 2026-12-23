-- Spark SQL. Each SELECT is a separate Superset virtual dataset.
-- 1. Overview: event grain. Do not sum distinct_sessions across hours/types.
SELECT h.run_id, h.source_id, h.event_date, h.hour_of_day, h.event_type,
       h.event_count, h.missing_session_events,
       h.event_count - h.missing_session_events AS events_with_session, p.published_at
FROM gold.v_hourly_behavior h
JOIN gold.publish_state p ON p.run_id = h.run_id AND p.stream_name = 'business';

-- 2. Conversion: keep additive counts. Compute ratios in Superset AFTER filtering.
WITH f AS (
  SELECT run_id, source_id, session_date, category_code, viewed_pairs AS n1,
         cart_after_view_pairs AS n2, purchased_after_cart_pairs AS n3, direct_purchase_pairs
  FROM gold.v_funnel_by_category
)
SELECT f.*, n1 - n2 AS lost_before_cart, n2 - n3 AS lost_after_cart,
       c.cart_pairs, c.abandoned_pairs, c.remove_pairs
FROM f JOIN gold.v_cart_abandonment c
  ON f.run_id = c.run_id AND f.source_id = c.source_id AND f.session_date = c.session_date
 AND f.category_code <=> c.category_code;

-- 3. Products: benchmark against the same source/category/day.
SELECT run_id, source_id, session_date, category_code, product_key, brand,
       viewed_pairs, cart_after_view_pairs, purchased_after_cart_pairs,
       conversion_rate, category_conversion_rate, conversion_gap, is_low_conversion
FROM gold.v_product_performance;

-- 4. Journey: source filter only, no date or category in this view.
SELECT run_id, source_id, from_event, to_event, transition_count
FROM gold.v_customer_journey;
