-- Generated from tables.json. ${ROOT} is substituted by scripts/init_tables.py. Never DROP tables here.

CREATE DATABASE IF NOT EXISTS bronze;

CREATE DATABASE IF NOT EXISTS silver;

CREATE DATABASE IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS bronze.events (
  event_id STRING,
  source_id STRING,
  source_file_id STRING,
  source_row_number BIGINT,
  event_time STRING,
  event_type STRING,
  product_id STRING,
  category_id STRING,
  category_code STRING,
  brand STRING,
  price STRING,
  user_id STRING,
  user_session STRING,
  batch_id STRING,
  ingestion_mode STRING,
  ingested_at TIMESTAMP,
  source_error STRING,
  raw_payload STRING
) USING DELTA
LOCATION '${ROOT}/tables/bronze/events';

CREATE TABLE IF NOT EXISTS bronze.ingestion_manifest (
  batch_id STRING,
  source_id STRING,
  source_file_id STRING,
  source_uri STRING,
  checksum STRING,
  chunk_uri STRING,
  chunk_checksum STRING,
  event_date DATE,
  ingestion_mode STRING,
  raw_bytes BIGINT,
  record_count BIGINT,
  status STRING,
  created_at TIMESTAMP,
  completed_at TIMESTAMP,
  error_message STRING
) USING DELTA
LOCATION '${ROOT}/tables/bronze/ingestion_manifest';

CREATE TABLE IF NOT EXISTS silver.fact_events (
  event_id STRING,
  source_id STRING,
  event_time TIMESTAMP,
  event_date DATE,
  event_type STRING,
  product_id BIGINT,
  category_id BIGINT,
  category_code STRING,
  brand STRING,
  price DECIMAL(18,4),
  user_id BIGINT,
  user_session STRING,
  user_key STRING,
  product_key STRING,
  session_missing BOOLEAN,
  price_valid BOOLEAN,
  batch_id STRING,
  ingested_at TIMESTAMP
) USING DELTA
LOCATION '${ROOT}/tables/silver/fact_events';

CREATE TABLE IF NOT EXISTS silver.quarantine_events (
  event_id STRING,
  source_id STRING,
  batch_id STRING,
  reason STRING,
  raw_payload STRING,
  observed_at TIMESTAMP
) USING DELTA
LOCATION '${ROOT}/tables/silver/quarantine_events';

CREATE TABLE IF NOT EXISTS silver.data_quality_metrics (
  batch_id STRING,
  source_id STRING,
  rule_name STRING,
  input_records BIGINT,
  affected_records BIGINT,
  measured_at TIMESTAMP
) USING DELTA
LOCATION '${ROOT}/tables/silver/data_quality_metrics';

CREATE TABLE IF NOT EXISTS silver.source_progress (
  source_id STRING,
  coverage_start TIMESTAMP,
  complete_through TIMESTAMP,
  updated_at TIMESTAMP
) USING DELTA
LOCATION '${ROOT}/tables/silver/source_progress';

CREATE TABLE IF NOT EXISTS silver.fact_sessions (
  session_key STRING,
  source_id STRING,
  user_key STRING,
  session_start TIMESTAMP,
  session_end TIMESTAMP,
  session_date DATE,
  duration_seconds BIGINT,
  event_count BIGINT,
  view_count BIGINT,
  cart_count BIGINT,
  remove_count BIGINT,
  purchase_count BIGINT,
  unique_products BIGINT,
  has_purchase BOOLEAN,
  is_finalized BOOLEAN,
  is_censored BOOLEAN,
  updated_batch_id STRING
) USING DELTA
LOCATION '${ROOT}/tables/silver/fact_sessions';

CREATE TABLE IF NOT EXISTS silver.fact_session_products (
  session_key STRING,
  product_key STRING,
  source_id STRING,
  session_date DATE,
  first_view_time TIMESTAMP,
  first_cart_time TIMESTAMP,
  first_cart_after_view_time TIMESTAMP,
  first_purchase_after_cart_time TIMESTAMP,
  first_purchase_after_any_cart_time TIMESTAMP,
  view_count BIGINT,
  cart_count BIGINT,
  remove_count BIGINT,
  purchase_count BIGINT,
  has_ordered_view_cart BOOLEAN,
  has_ordered_funnel BOOLEAN,
  is_finalized BOOLEAN,
  updated_batch_id STRING
) USING DELTA
LOCATION '${ROOT}/tables/silver/fact_session_products';

CREATE TABLE IF NOT EXISTS silver.dim_products (
  product_key STRING,
  source_id STRING,
  product_id BIGINT,
  category_id BIGINT,
  category_code STRING,
  brand STRING,
  metadata_event_time TIMESTAMP,
  updated_batch_id STRING
) USING DELTA
LOCATION '${ROOT}/tables/silver/dim_products';

CREATE TABLE IF NOT EXISTS gold.funnel_daily (
  run_id STRING,
  source_id STRING,
  session_date DATE,
  viewed_pairs BIGINT,
  cart_after_view_pairs BIGINT,
  purchased_after_cart_pairs BIGINT,
  direct_purchase_pairs BIGINT,
  view_to_cart_rate DOUBLE,
  cart_to_purchase_rate DOUBLE,
  conversion_rate DOUBLE
) USING DELTA
LOCATION '${ROOT}/tables/gold/funnel_daily';

CREATE TABLE IF NOT EXISTS gold.funnel_by_category (
  run_id STRING,
  source_id STRING,
  session_date DATE,
  viewed_pairs BIGINT,
  cart_after_view_pairs BIGINT,
  purchased_after_cart_pairs BIGINT,
  direct_purchase_pairs BIGINT,
  view_to_cart_rate DOUBLE,
  cart_to_purchase_rate DOUBLE,
  conversion_rate DOUBLE,
  category_code STRING
) USING DELTA
LOCATION '${ROOT}/tables/gold/funnel_by_category';

CREATE TABLE IF NOT EXISTS gold.cart_abandonment (
  run_id STRING,
  source_id STRING,
  session_date DATE,
  category_code STRING,
  cart_pairs BIGINT,
  purchased_after_any_cart_pairs BIGINT,
  abandoned_pairs BIGINT,
  remove_pairs BIGINT,
  abandonment_rate DOUBLE
) USING DELTA
LOCATION '${ROOT}/tables/gold/cart_abandonment';

CREATE TABLE IF NOT EXISTS gold.product_performance (
  run_id STRING,
  source_id STRING,
  session_date DATE,
  viewed_pairs BIGINT,
  cart_after_view_pairs BIGINT,
  purchased_after_cart_pairs BIGINT,
  direct_purchase_pairs BIGINT,
  view_to_cart_rate DOUBLE,
  cart_to_purchase_rate DOUBLE,
  conversion_rate DOUBLE,
  product_key STRING,
  category_code STRING,
  brand STRING,
  category_conversion_rate DOUBLE,
  conversion_gap DOUBLE,
  is_low_conversion BOOLEAN
) USING DELTA
LOCATION '${ROOT}/tables/gold/product_performance';

CREATE TABLE IF NOT EXISTS gold.customer_journey (
  run_id STRING,
  source_id STRING,
  from_event STRING,
  to_event STRING,
  transition_count BIGINT
) USING DELTA
LOCATION '${ROOT}/tables/gold/customer_journey';

CREATE TABLE IF NOT EXISTS gold.hourly_behavior (
  run_id STRING,
  source_id STRING,
  event_date DATE,
  hour_of_day INT,
  event_type STRING,
  event_count BIGINT,
  distinct_sessions BIGINT,
  missing_session_events BIGINT
) USING DELTA
LOCATION '${ROOT}/tables/gold/hourly_behavior';

CREATE TABLE IF NOT EXISTS gold.purchase_features (
  feature_id STRING,
  session_key STRING,
  source_id STRING,
  session_start TIMESTAMP,
  session_end TIMESTAMP,
  observation_time TIMESTAMP,
  observation_interaction_count INT,
  split STRING,
  view_count DOUBLE,
  unique_viewed_product_count DOUBLE,
  observed_duration_minutes DOUBLE,
  view_rate_per_minute DOUBLE,
  max_product_popularity DOUBLE,
  min_product_popularity DOUBLE,
  mean_observed_view_dwell_minutes DOUBLE,
  unique_viewed_category_count DOUBLE,
  session_start_hour_utc DOUBLE,
  session_start_day_of_week DOUBLE,
  is_weekend DOUBLE,
  session_start_day_of_year DOUBLE,
  cart_event_count DOUBLE,
  remove_from_cart_event_count DOUBLE,
  label INT,
  label_exclusion_reason STRING,
  policy_version STRING,
  is_current BOOLEAN,
  updated_batch_id STRING,
  feature_updated_at TIMESTAMP
) USING DELTA
LOCATION '${ROOT}/tables/gold/purchase_features';

CREATE TABLE IF NOT EXISTS gold.purchase_predictions (
  feature_id STRING,
  session_key STRING,
  source_id STRING,
  observation_time TIMESTAMP,
  model_version STRING,
  probability DOUBLE,
  prediction INT,
  scored_at TIMESTAMP,
  batch_id STRING
) USING DELTA
LOCATION '${ROOT}/tables/gold/purchase_predictions';

CREATE TABLE IF NOT EXISTS gold.ml_evaluation (
  model_version STRING,
  split STRING,
  eligible_count BIGINT,
  positive_count BIGINT,
  threshold DOUBLE,
  precision DOUBLE,
  recall DOUBLE,
  f1 DOUBLE,
  roc_auc DOUBLE,
  pr_auc DOUBLE,
  training_seconds DOUBLE,
  evaluated_at TIMESTAMP
) USING DELTA
LOCATION '${ROOT}/tables/gold/ml_evaluation';

CREATE TABLE IF NOT EXISTS gold.model_registry (
  model_version STRING,
  source_id STRING,
  model_type STRING,
  policy_version STRING,
  feature_schema_hash STRING,
  training_snapshot STRING,
  model_uri STRING,
  threshold DOUBLE,
  trained_at TIMESTAMP,
  status STRING
) USING DELTA
LOCATION '${ROOT}/tables/gold/model_registry';

CREATE TABLE IF NOT EXISTS gold.pipeline_health (
  run_id STRING,
  batch_id STRING,
  source_id STRING,
  step STRING,
  status STRING,
  input_records BIGINT,
  valid_records BIGINT,
  invalid_records BIGINT,
  processing_seconds DOUBLE,
  last_event_time TIMESTAMP,
  last_ingested_at TIMESTAMP,
  started_at TIMESTAMP,
  finished_at TIMESTAMP,
  message STRING
) USING DELTA
LOCATION '${ROOT}/tables/gold/pipeline_health';

CREATE TABLE IF NOT EXISTS gold.publish_state (
  stream_name STRING,
  run_id STRING,
  published_at TIMESTAMP
) USING DELTA
LOCATION '${ROOT}/tables/gold/publish_state';

CREATE VIEW IF NOT EXISTS gold.v_funnel_daily AS SELECT t.* FROM gold.funnel_daily t JOIN gold.publish_state p ON t.run_id=p.run_id WHERE p.stream_name='business';

CREATE VIEW IF NOT EXISTS gold.v_funnel_by_category AS SELECT t.* FROM gold.funnel_by_category t JOIN gold.publish_state p ON t.run_id=p.run_id WHERE p.stream_name='business';

CREATE VIEW IF NOT EXISTS gold.v_cart_abandonment AS SELECT t.* FROM gold.cart_abandonment t JOIN gold.publish_state p ON t.run_id=p.run_id WHERE p.stream_name='business';

CREATE VIEW IF NOT EXISTS gold.v_product_performance AS SELECT t.* FROM gold.product_performance t JOIN gold.publish_state p ON t.run_id=p.run_id WHERE p.stream_name='business';

CREATE VIEW IF NOT EXISTS gold.v_customer_journey AS SELECT t.* FROM gold.customer_journey t JOIN gold.publish_state p ON t.run_id=p.run_id WHERE p.stream_name='business';

CREATE VIEW IF NOT EXISTS gold.v_hourly_behavior AS SELECT t.* FROM gold.hourly_behavior t JOIN gold.publish_state p ON t.run_id=p.run_id WHERE p.stream_name='business';

CREATE VIEW IF NOT EXISTS gold.v_purchase_predictions AS SELECT p.* FROM gold.purchase_predictions p JOIN gold.purchase_features f ON p.feature_id=f.feature_id AND f.is_current=true AND p.scored_at > f.feature_updated_at JOIN gold.model_registry m ON p.model_version=m.model_version AND m.status='ACTIVE' AND m.source_id=p.source_id AND m.policy_version=f.policy_version;
