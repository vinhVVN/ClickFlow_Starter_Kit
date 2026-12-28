SELECT source_id, session_date,
       COUNT(*) AS sessions,
       COUNT_IF(has_purchase) AS purchasing_sessions,
       SUM(event_count) AS session_events,
       COUNT_IF(is_finalized) AS finalized_sessions
FROM silver.fact_sessions
GROUP BY source_id, session_date