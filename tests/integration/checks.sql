-- Read-only checks after owners implement pipeline. Do not run on unverified schema.
SELECT COUNT(*) AS records, COUNT(DISTINCT event_id) AS unique_events FROM bronze.events;
SELECT COUNT(*) AS records, COUNT(DISTINCT event_id) AS unique_events FROM silver.fact_events;
SELECT source_id, batch_id, COUNT(*) AS invalid FROM silver.quarantine_events GROUP BY source_id,batch_id;
SELECT session_key, COUNT(*) AS n FROM silver.fact_sessions GROUP BY session_key HAVING n > 1;
SELECT session_key, product_key, COUNT(*) AS n FROM silver.fact_session_products GROUP BY session_key,product_key HAVING n > 1;
SELECT * FROM gold.v_funnel_daily WHERE purchased_after_cart_pairs > cart_after_view_pairs OR cart_after_view_pairs > viewed_pairs;
SELECT * FROM gold.publish_state;
SELECT source_id, policy_version, COUNT(*) AS active_models FROM gold.model_registry WHERE status='ACTIVE' GROUP BY source_id,policy_version HAVING active_models > 1;
SELECT feature_id,model_version,COUNT(*) AS n FROM gold.purchase_predictions GROUP BY feature_id,model_version HAVING n > 1;
SELECT * FROM gold.v_purchase_predictions LIMIT 10;
