-- Spark SQL, UTC. Read only. Compare snapshots with TV3_HANDOFF_PASS.
WITH e AS (
  SELECT source_id, COUNT(*) AS events,
         COUNT_IF(session_missing) AS missing,
         COUNT_IF(NOT session_missing) AS eligible
  FROM silver.fact_events GROUP BY source_id
), s AS (
  SELECT source_id, COUNT(*) AS sessions, COUNT(DISTINCT session_key) AS unique_keys,
         SUM(event_count) AS mapped, COUNT_IF(is_finalized) AS finalized,
         COUNT_IF(is_censored) AS censored,
         COUNT_IF(NOT COALESCE(
           event_count = view_count + cart_count + remove_count + purchase_count
           AND event_count > 0 AND unique_products BETWEEN 1 AND event_count
           AND is_censored <> is_finalized AND has_purchase = (purchase_count > 0)
           AND session_end >= session_start AND session_date = TO_DATE(session_start)
           AND duration_seconds = CAST(session_end AS BIGINT) - CAST(session_start AS BIGINT)
           AND updated_batch_id IS NOT NULL, FALSE)) AS invalid
  FROM silver.fact_sessions GROUP BY source_id
)
SELECT source_id, events, missing, eligible, sessions, unique_keys, mapped, finalized, censored, invalid,
       CASE WHEN sessions = unique_keys AND invalid = 0 AND mapped = eligible
                 AND missing + eligible = events AND finalized + censored = sessions
            THEN 'OK' ELSE 'CHECK' END AS result
FROM e FULL OUTER JOIN s USING (source_id)
ORDER BY source_id;
