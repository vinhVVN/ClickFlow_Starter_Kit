-- Spark SQL for ML15 (Superset ML Dashboard via Spark Thrift Server).
-- Run one statement at a time in Superset SQL Lab; do NOT import CSV.
-- Note: Results represent offline batch replay/evaluation on historical REES46 Cosmetics data.

-- 0. Smoke check: verify ACTIVE model, non-empty prediction view, and evaluation rows.
WITH active_model AS (
    SELECT COUNT(*) AS active_models,
           MAX(model_version) AS active_version,
           MAX(threshold) AS active_threshold
    FROM gold.model_registry
    WHERE status = 'ACTIVE'
), pred_stats AS (
    SELECT COUNT(*) AS scored_rows,
           COUNT(DISTINCT feature_id) AS distinct_features,
           MIN(model_version) AS min_model_version,
           MAX(model_version) AS max_model_version
    FROM gold.v_purchase_predictions
)
SELECT a.active_models,
       a.active_version,
       a.active_threshold,
       p.scored_rows,
       p.distinct_features,
       CASE
           WHEN a.active_models <> 1 THEN 'CHECK_ACTIVE_MODEL'
           WHEN p.scored_rows = 0 THEN 'EMPTY_PREDICTIONS'
           WHEN p.scored_rows <> p.distinct_features THEN 'DUPLICATE_FEATURE_ID'
           WHEN p.min_model_version <> a.active_version
                OR p.max_model_version <> a.active_version THEN 'MODEL_VERSION_MISMATCH'
           ELSE 'OK'
       END AS status
FROM active_model a
CROSS JOIN pred_stats p;

-- 1. KPI Overview (Big Number cards & Active Model Metadata).
SELECT p.source_id,
       p.model_version,
       m.model_type,
       m.policy_version,
       m.threshold,
       m.trained_at,
       COUNT(*) AS scored_sessions,
       SUM(CASE WHEN p.prediction = 1 THEN 1 ELSE 0 END) AS predicted_buyers,
       SUM(CASE WHEN p.prediction = 1 THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0) AS predicted_buyer_rate,
       AVG(p.probability) AS avg_probability,
       MAX(p.scored_at) AS last_scored_at
FROM gold.v_purchase_predictions p
JOIN gold.model_registry m
  ON p.model_version = m.model_version
 AND m.status = 'ACTIVE'
GROUP BY p.source_id, p.model_version, m.model_type, m.policy_version, m.threshold, m.trained_at;

-- 2. Probability Distribution (Bar Chart by 0.1 probability bucket).
SELECT p.source_id,
       p.model_version,
       CAST(LEAST(FLOOR(p.probability * 10), 9) AS INT) AS bucket_id,
       CONCAT(
           CAST(LEAST(FLOOR(p.probability * 10), 9) / 10.0 AS STRING),
           ' - ',
           CAST((LEAST(FLOOR(p.probability * 10), 9) + 1) / 10.0 AS STRING)
       ) AS probability_bucket,
       COUNT(*) AS session_count,
       SUM(CASE WHEN p.prediction = 1 THEN 1 ELSE 0 END) AS predicted_buyers,
       SUM(CASE WHEN p.prediction = 0 THEN 1 ELSE 0 END) AS predicted_non_buyers
FROM gold.v_purchase_predictions p
GROUP BY p.source_id,
         p.model_version,
         CAST(LEAST(FLOOR(p.probability * 10), 9) AS INT),
         CONCAT(
             CAST(LEAST(FLOOR(p.probability * 10), 9) / 10.0 AS STRING),
             ' - ',
             CAST((LEAST(FLOOR(p.probability * 10), 9) + 1) / 10.0 AS STRING)
         )
ORDER BY bucket_id;

-- 3. Daily Prediction Trend (Time-series chart; supports Superset date/model filters).
SELECT p.source_id,
       p.model_version,
       CAST(p.observation_time AS DATE) AS observation_date,
       COUNT(*) AS scored_sessions,
       SUM(CASE WHEN p.prediction = 1 THEN 1 ELSE 0 END) AS predicted_buyers,
       SUM(CASE WHEN p.prediction = 1 THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0) AS predicted_buyer_rate,
       AVG(p.probability) AS avg_probability
FROM gold.v_purchase_predictions p
GROUP BY p.source_id, p.model_version, CAST(p.observation_time AS DATE)
ORDER BY observation_date;

-- 4. Model Evaluation Comparison (RF vs Constant Baseline on validation & test).
SELECT e.model_version,
       e.split,
       e.eligible_count,
       e.positive_count,
       e.positive_count * 1.0 / NULLIF(e.eligible_count, 0) AS class_prevalence,
       e.threshold,
       e.precision,
       e.recall,
       e.f1,
       e.roc_auc,
       e.pr_auc,
       e.training_seconds,
       e.evaluated_at
FROM gold.ml_evaluation e
ORDER BY e.evaluated_at DESC, e.model_version, e.split;

-- 5. Offline Actual vs Predicted Audit by Temporal Split (no PII exposed).
SELECT p.source_id,
       p.model_version,
       f.split,
       COUNT(*) AS labeled_sessions,
       SUM(CASE WHEN f.label = 1 THEN 1 ELSE 0 END) AS actual_buyers,
       SUM(CASE WHEN p.prediction = 1 THEN 1 ELSE 0 END) AS predicted_buyers,
       SUM(CASE WHEN f.label = 1 THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0) AS actual_buy_rate,
       SUM(CASE WHEN p.prediction = 1 THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0) AS predicted_buy_rate,
       AVG(p.probability) AS avg_probability
FROM gold.v_purchase_predictions p
JOIN gold.purchase_features f
  ON p.feature_id = f.feature_id
 AND f.is_current = true
WHERE f.label IS NOT NULL
GROUP BY p.source_id, p.model_version, f.split
ORDER BY f.split;
