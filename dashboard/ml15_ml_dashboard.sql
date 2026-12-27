-- ML15 Spark SQL: execute one named query at a time through Spark Thrift.
-- Historical Cosmetics / EPP f14 / T=5 / offline predictions. No CSV handoff.
-- prediction_daily is an aggregated virtual dataset without personal identifiers.
-- Ratios in Superset: SUM(numerator)/NULLIF(SUM(denominator),0), never AVG(ratio).
-- Scope date filters to prediction charts; split filters to evaluation/audit.

-- name: readiness
WITH active_model AS (
 SELECT * FROM gold.model_registry
 WHERE source_id='cosmetics' AND policy_version='epp_v4_cosmetics_t05' AND status='ACTIVE'
), scoped AS (
 SELECT p.*, f.split, f.label, m.policy_version, m.model_type, m.threshold, m.trained_at, m.training_snapshot
 FROM gold.v_purchase_predictions p
 JOIN active_model m ON p.model_version=m.model_version AND p.source_id=m.source_id
 JOIN gold.purchase_features f ON p.feature_id=f.feature_id AND f.source_id=p.source_id
   AND f.policy_version=m.policy_version AND f.is_current=true AND p.scored_at>f.feature_updated_at
 WHERE (SELECT COUNT(*) FROM active_model)=1
),
stats AS (
 SELECT COUNT(*) AS scored_rows, MAX(scored_at) AS last_scored_at, COUNT(DISTINCT feature_id) AS distinct_features,
 COUNT(DISTINCT session_key) AS distinct_sessions,
 SUM(CASE WHEN probability IS NULL OR isnan(probability) OR probability<0 OR probability>1
   OR prediction IS NULL OR prediction NOT IN (0,1)
   OR prediction<>CAST(probability>=threshold AS INT) THEN 1 ELSE 0 END) AS invalid_scores
 FROM scoped
)
SELECT (SELECT COUNT(*) FROM active_model) AS active_models, stats.*,
 CASE WHEN (SELECT COUNT(*) FROM active_model)<>1 THEN 'CHECK_ACTIVE_MODEL'
 WHEN scored_rows=0 THEN 'EMPTY_PREDICTIONS'
 WHEN scored_rows<>distinct_features OR scored_rows<>distinct_sessions THEN 'DUPLICATE_KEYS'
 WHEN invalid_scores>0 THEN 'INVALID_SCORES' ELSE 'OK' END AS status FROM stats;

-- name: prediction_daily
WITH active_model AS (
 SELECT * FROM gold.model_registry
 WHERE source_id='cosmetics' AND policy_version='epp_v4_cosmetics_t05' AND status='ACTIVE'
), scoped AS (
 SELECT p.*, f.split, f.label, m.policy_version, m.model_type, m.threshold, m.trained_at, m.training_snapshot
 FROM gold.v_purchase_predictions p
 JOIN active_model m ON p.model_version=m.model_version AND p.source_id=m.source_id
 JOIN gold.purchase_features f ON p.feature_id=f.feature_id AND f.source_id=p.source_id
   AND f.policy_version=m.policy_version AND f.is_current=true AND p.scored_at>f.feature_updated_at
 WHERE (SELECT COUNT(*) FROM active_model)=1
)
SELECT source_id, model_version, policy_version, model_type, threshold, trained_at, training_snapshot,
 CAST(observation_time AS DATE) AS observation_date, split,
 CASE WHEN probability BETWEEN 0 AND 1 AND NOT isnan(probability)
 THEN CAST(LEAST(FLOOR(probability*10),9) AS INT) END AS bucket_id,
 COUNT(*) AS scored_sessions,
 SUM(CASE WHEN prediction=1 THEN 1 ELSE 0 END) AS predicted_buyers,
 SUM(probability) AS probability_sum,
 SUM(CASE WHEN label IS NOT NULL THEN 1 ELSE 0 END) AS labeled_sessions,
 SUM(CASE WHEN label=1 THEN 1 ELSE 0 END) AS actual_buyers,
 SUM(CASE WHEN label IS NOT NULL AND prediction=1 THEN 1 ELSE 0 END) AS labeled_predicted_buyers,
 MAX(scored_at) AS last_scored_at
FROM scoped GROUP BY source_id, model_version, policy_version, model_type, threshold, trained_at, training_snapshot,
 CAST(observation_time AS DATE), split,
 CASE WHEN probability BETWEEN 0 AND 1 AND NOT isnan(probability)
 THEN CAST(LEAST(FLOOR(probability*10),9) AS INT) END;

-- name: overview
WITH active_model AS (
 SELECT * FROM gold.model_registry
 WHERE source_id='cosmetics' AND policy_version='epp_v4_cosmetics_t05' AND status='ACTIVE'
), scoped AS (
 SELECT p.*, f.split, f.label, m.policy_version, m.model_type, m.threshold, m.trained_at, m.training_snapshot
 FROM gold.v_purchase_predictions p
 JOIN active_model m ON p.model_version=m.model_version AND p.source_id=m.source_id
 JOIN gold.purchase_features f ON p.feature_id=f.feature_id AND f.source_id=p.source_id
   AND f.policy_version=m.policy_version AND f.is_current=true AND p.scored_at>f.feature_updated_at
 WHERE (SELECT COUNT(*) FROM active_model)=1
)
SELECT COUNT(*) AS scored_sessions, SUM(CASE WHEN prediction=1 THEN 1 ELSE 0 END) AS predicted_buyers,
 SUM(CASE WHEN prediction=1 THEN 1 ELSE 0 END)*1.0/NULLIF(COUNT(*),0) AS predicted_buyer_rate,
 AVG(probability) AS avg_probability, MAX(scored_at) AS last_scored_at FROM scoped;

-- name: distribution
WITH active_model AS (
 SELECT * FROM gold.model_registry
 WHERE source_id='cosmetics' AND policy_version='epp_v4_cosmetics_t05' AND status='ACTIVE'
), scoped AS (
 SELECT p.*, f.split, f.label, m.policy_version, m.model_type, m.threshold, m.trained_at, m.training_snapshot
 FROM gold.v_purchase_predictions p
 JOIN active_model m ON p.model_version=m.model_version AND p.source_id=m.source_id
 JOIN gold.purchase_features f ON p.feature_id=f.feature_id AND f.source_id=p.source_id
   AND f.policy_version=m.policy_version AND f.is_current=true AND p.scored_at>f.feature_updated_at
 WHERE (SELECT COUNT(*) FROM active_model)=1
),
buckets AS (SELECT EXPLODE(SEQUENCE(0,9)) AS bucket_id),
counts AS (
 SELECT CAST(LEAST(FLOOR(probability*10),9) AS INT) AS bucket_id, COUNT(*) AS session_count
 FROM scoped WHERE probability BETWEEN 0 AND 1 AND NOT isnan(probability)
 GROUP BY CAST(LEAST(FLOOR(probability*10),9) AS INT)
)
SELECT b.bucket_id, COALESCE(c.session_count,0) AS session_count
FROM buckets b LEFT JOIN counts c ON b.bucket_id=c.bucket_id ORDER BY b.bucket_id;

-- name: trend
WITH active_model AS (
 SELECT * FROM gold.model_registry
 WHERE source_id='cosmetics' AND policy_version='epp_v4_cosmetics_t05' AND status='ACTIVE'
), scoped AS (
 SELECT p.*, f.split, f.label, m.policy_version, m.model_type, m.threshold, m.trained_at, m.training_snapshot
 FROM gold.v_purchase_predictions p
 JOIN active_model m ON p.model_version=m.model_version AND p.source_id=m.source_id
 JOIN gold.purchase_features f ON p.feature_id=f.feature_id AND f.source_id=p.source_id
   AND f.policy_version=m.policy_version AND f.is_current=true AND p.scored_at>f.feature_updated_at
 WHERE (SELECT COUNT(*) FROM active_model)=1
)
SELECT CAST(observation_time AS DATE) AS observation_date, COUNT(*) AS scored_sessions,
 SUM(CASE WHEN prediction=1 THEN 1 ELSE 0 END) AS predicted_buyers
FROM scoped GROUP BY CAST(observation_time AS DATE) ORDER BY observation_date;

-- name: evaluation
WITH active_model AS (
 SELECT * FROM gold.model_registry
 WHERE source_id='cosmetics' AND policy_version='epp_v4_cosmetics_t05' AND status='ACTIVE'
), expected_models AS (
 SELECT model_version, 'Random Forest' AS model_name, policy_version, training_snapshot FROM active_model
 UNION ALL
 SELECT CONCAT('constant_baseline_',policy_version,'_',training_snapshot),
 'Constant baseline', policy_version, training_snapshot FROM active_model
), splits AS (SELECT EXPLODE(ARRAY('validation','test')) AS split)
SELECT m.model_version, m.model_name, m.policy_version, m.training_snapshot, s.split,
 e.eligible_count, e.positive_count,
 e.positive_count*1.0/NULLIF(e.eligible_count,0) AS class_prevalence,
 e.threshold, e.precision, e.recall, e.f1, e.roc_auc, e.pr_auc, e.training_seconds, e.evaluated_at,
 CASE WHEN e.model_version IS NULL THEN 'MISSING_EVALUATION' ELSE 'AVAILABLE' END AS evaluation_status
FROM expected_models m CROSS JOIN splits s
LEFT JOIN gold.ml_evaluation e ON e.model_version=m.model_version AND e.split=s.split
WHERE (SELECT COUNT(*) FROM active_model)=1;

-- name: audit
WITH active_model AS (
 SELECT * FROM gold.model_registry
 WHERE source_id='cosmetics' AND policy_version='epp_v4_cosmetics_t05' AND status='ACTIVE'
), scoped AS (
 SELECT p.*, f.split, f.label, m.policy_version, m.model_type, m.threshold, m.trained_at, m.training_snapshot
 FROM gold.v_purchase_predictions p
 JOIN active_model m ON p.model_version=m.model_version AND p.source_id=m.source_id
 JOIN gold.purchase_features f ON p.feature_id=f.feature_id AND f.source_id=p.source_id
   AND f.policy_version=m.policy_version AND f.is_current=true AND p.scored_at>f.feature_updated_at
 WHERE (SELECT COUNT(*) FROM active_model)=1
)
SELECT split, COUNT(*) AS labeled_sessions,
 SUM(CASE WHEN label=1 THEN 1 ELSE 0 END) AS actual_buyers,
 SUM(CASE WHEN prediction=1 THEN 1 ELSE 0 END) AS predicted_buyers,
 AVG(CAST(label AS DOUBLE)) AS actual_buy_rate, AVG(CAST(prediction AS DOUBLE)) AS predicted_buy_rate
FROM scoped WHERE label IS NOT NULL GROUP BY split;

-- name: model_metadata
SELECT model_version, source_id, model_type, policy_version, threshold, trained_at, training_snapshot, status
FROM gold.model_registry
WHERE source_id='cosmetics' AND policy_version='epp_v4_cosmetics_t05' AND status='ACTIVE';

-- name: coverage
SELECT source_id, coverage_start, complete_through, updated_at
FROM silver.source_progress WHERE source_id='cosmetics';
