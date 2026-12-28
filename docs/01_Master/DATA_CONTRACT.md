# DATA_CONTRACT — v1.0

Chuẩn máy đọc: `contracts/tables.json`, `contracts/create_tables.sql`. Tên, kiểu, grain, khóa và owner dưới đây đồng bộ. Khóa là invariant ứng dụng, Delta không tự enforce unique. Các field null mặc định trong DDL; job phải kiểm tra required keys. Không partition theo user/product. MVP bảng không partition, TV1/TV3 đo size/file trước khi thay layout.

## Quy tắc thống nhất

- Raw 9 trường string; source_id whitelist `multi_category`, `cosmetics`. event_id = SHA256 JSON array UTF-8 compact [source_id, source_file_id, logical row number]; source_file_id SHA256 CSV bytes sau giải nén. Key user/product source_id + ":" + ID; session_key = SHA256 compact JSON [source_id, user_id dạng string thập phân chuẩn hóa từ BIGINT, user_session string gốc trim]. Spark dùng `sha2(to_json(array(source_id,cast(user_id as string),user_session)),256)` với user_id chuyển string; Python helper tương tự. EPP feature_id dùng SHA256 của Spark to_json(array(session_key, observation_time UTC ISO-8601 với 6 chữ số microsecond và Z, policy_version)); policy mã hóa T. Khi cutoff/vector thay đổi, feature_updated_at buộc prediction cũ ẩn đến khi chấm điểm lại. Stable IDs không dựa random/monotonic. Dùng đúng canonical JSON (UTF-8, ensure_ascii=False, no spaces); test Unicode/collision nếu nguồn thay đổi.
- Timestamp UTC; strict ordering >; duplicate event_id chỉ nếu cùng identity; content giống nhưng ID khác giữ. Keys event/source/batch bắt buộc. `source_error` / `raw_payload` chỉ lưu lỗi cấu trúc. Brand/category trim/lower, null→unknown; price invalid/âm NULL + price_valid=false, giữ event; required timestamp/user/product/type lỗi quarantine. user_session trim, null/empty -> session_missing=true; không đưa vào KPI phiên.
- `source_progress`: inclusive coverage_start/exclusive complete_through, mọi chunk đã Silver-ready. Session finalized nếu start>=coverage_start+30m, end+30m<=complete_through. Censored nếu thiếu biên/coverage; late event sửa session cũ. Session key gốc; fallback timeout sessionization là P2, không trộn KPI. `is_censored` true khi thiếu biên trái hoặc phiên chưa đủ coverage phải gắn flag/không dùng label. TV3 cập nhật finalized khi coverage tiến.
- Business funnel grain cặp session/product, cohort ngày session_start, finalized only. N1 view, N2 cart after view, N3 purchase after valid cart (strict >). Rate fractional 0..1, denominator 0 => NULL. Direct purchase pairs là cặp purchase nhưng không đủ funnel. Abandonment denominator mọi cart pair; purchase strictly after any cart; remove riêng. Category theo dim tại snapshot; no causal claim. Hourly UTC event counts, distinct sessions có thể null, không cộng distinct across hours. Product gap = conversion_rate - category_conversion_rate, low conversion nếu min viewed_pairs đạt và gap<0; category benchmark cùng nguồn/ngày. Customer journey chuyển tiếp liền kề, timestamp tie ambiguous excluded.
- Gold snapshots nghiệp vụ run_id=batch_id, full aggregate từ Silver entities, key gồm run_id; TV2 publish pointer only after all commits. Views v_* join published run. No manual CSV. Feature/predictions merge current keys, one active model/source/policy. ML EPP Cosmetics theo policy T được chọn (job mặc định T=5), exclude prior purchase/tie cutoff; label NULL nếu không đủ điều kiện; label không thuộc vector feature. Model fit train-only, time split full session. Schema changes approved with PR.

## Bảng và schema

### `bronze.events`
Owner TV2 | Grain: Một sự kiện gốc | Key: event_id | Location: `${ROOT}/tables/bronze/events`

| Field | SQL type |
|---|---|
| `event_id` | STRING |
| `source_id` | STRING |
| `source_file_id` | STRING |
| `source_row_number` | BIGINT |
| `event_time` | STRING |
| `event_type` | STRING |
| `product_id` | STRING |
| `category_id` | STRING |
| `category_code` | STRING |
| `brand` | STRING |
| `price` | STRING |
| `user_id` | STRING |
| `user_session` | STRING |
| `batch_id` | STRING |
| `ingestion_mode` | STRING |
| `ingested_at` | TIMESTAMP |
| `source_error` | STRING |
| `raw_payload` | STRING |

### `bronze.ingestion_manifest`
Owner TV2 | Grain: Một chunk/batch | Key: batch_id | Location: `${ROOT}/tables/bronze/ingestion_manifest`

| Field | SQL type |
|---|---|
| `batch_id` | STRING |
| `source_id` | STRING |
| `source_file_id` | STRING |
| `source_uri` | STRING |
| `checksum` | STRING |
| `chunk_uri` | STRING |
| `chunk_checksum` | STRING |
| `event_date` | DATE |
| `ingestion_mode` | STRING |
| `raw_bytes` | BIGINT |
| `record_count` | BIGINT |
| `status` | STRING |
| `created_at` | TIMESTAMP |
| `completed_at` | TIMESTAMP |
| `error_message` | STRING |

### `silver.fact_events`
Owner TV2 | Grain: Một valid event | Key: event_id | Location: `${ROOT}/tables/silver/fact_events`

| Field | SQL type |
|---|---|
| `event_id` | STRING |
| `source_id` | STRING |
| `event_time` | TIMESTAMP |
| `event_date` | DATE |
| `event_type` | STRING |
| `product_id` | BIGINT |
| `category_id` | BIGINT |
| `category_code` | STRING |
| `brand` | STRING |
| `price` | DECIMAL(18,4) |
| `user_id` | BIGINT |
| `user_session` | STRING |
| `user_key` | STRING |
| `product_key` | STRING |
| `session_missing` | BOOLEAN |
| `price_valid` | BOOLEAN |
| `batch_id` | STRING |
| `ingested_at` | TIMESTAMP |

### `silver.quarantine_events`
Owner TV2 | Grain: Một event lỗi; reason có thể chứa nhiều lý do | Key: event_id | Location: `${ROOT}/tables/silver/quarantine_events`

| Field | SQL type |
|---|---|
| `event_id` | STRING |
| `source_id` | STRING |
| `batch_id` | STRING |
| `reason` | STRING |
| `raw_payload` | STRING |
| `observed_at` | TIMESTAMP |

### `silver.data_quality_metrics`
Owner TV2 | Grain: Một batch × rule | Key: batch_id, rule_name | Location: `${ROOT}/tables/silver/data_quality_metrics`

| Field | SQL type |
|---|---|
| `batch_id` | STRING |
| `source_id` | STRING |
| `rule_name` | STRING |
| `input_records` | BIGINT |
| `affected_records` | BIGINT |
| `measured_at` | TIMESTAMP |

### `silver.source_progress`
Owner TV2 | Grain: Một nguồn, khoảng event time đã nhận đầy đủ | Key: source_id | Location: `${ROOT}/tables/silver/source_progress`

| Field | SQL type |
|---|---|
| `source_id` | STRING |
| `coverage_start` | TIMESTAMP |
| `complete_through` | TIMESTAMP |
| `updated_at` | TIMESTAMP |

### `silver.fact_sessions`
Owner TV3 | Grain: Một phiên gốc có source/user/session | Key: session_key | Location: `${ROOT}/tables/silver/fact_sessions`

| Field | SQL type |
|---|---|
| `session_key` | STRING |
| `source_id` | STRING |
| `user_key` | STRING |
| `session_start` | TIMESTAMP |
| `session_end` | TIMESTAMP |
| `session_date` | DATE |
| `duration_seconds` | BIGINT |
| `event_count` | BIGINT |
| `view_count` | BIGINT |
| `cart_count` | BIGINT |
| `remove_count` | BIGINT |
| `purchase_count` | BIGINT |
| `unique_products` | BIGINT |
| `has_purchase` | BOOLEAN |
| `is_finalized` | BOOLEAN |
| `is_censored` | BOOLEAN |
| `updated_batch_id` | STRING |

### `silver.fact_session_products`
Owner TV3 | Grain: Một cặp phiên–sản phẩm | Key: session_key, product_key | Location: `${ROOT}/tables/silver/fact_session_products`

| Field | SQL type |
|---|---|
| `session_key` | STRING |
| `product_key` | STRING |
| `source_id` | STRING |
| `session_date` | DATE |
| `first_view_time` | TIMESTAMP |
| `first_cart_time` | TIMESTAMP |
| `first_cart_after_view_time` | TIMESTAMP |
| `first_purchase_after_cart_time` | TIMESTAMP |
| `first_purchase_after_any_cart_time` | TIMESTAMP |
| `view_count` | BIGINT |
| `cart_count` | BIGINT |
| `remove_count` | BIGINT |
| `purchase_count` | BIGINT |
| `has_ordered_view_cart` | BOOLEAN |
| `has_ordered_funnel` | BOOLEAN |
| `is_finalized` | BOOLEAN |
| `updated_batch_id` | STRING |

### `silver.dim_products`
Owner TV3 | Grain: Một sản phẩm trong một nguồn | Key: product_key | Location: `${ROOT}/tables/silver/dim_products`

| Field | SQL type |
|---|---|
| `product_key` | STRING |
| `source_id` | STRING |
| `product_id` | BIGINT |
| `category_id` | BIGINT |
| `category_code` | STRING |
| `brand` | STRING |
| `metadata_event_time` | TIMESTAMP |
| `updated_batch_id` | STRING |

### `gold.funnel_daily`
Owner TV3 | Grain: Một snapshot × nguồn × cohort ngày | Key: run_id, source_id, session_date | Location: `${ROOT}/tables/gold/funnel_daily`

| Field | SQL type |
|---|---|
| `run_id` | STRING |
| `source_id` | STRING |
| `session_date` | DATE |
| `viewed_pairs` | BIGINT |
| `cart_after_view_pairs` | BIGINT |
| `purchased_after_cart_pairs` | BIGINT |
| `direct_purchase_pairs` | BIGINT |
| `view_to_cart_rate` | DOUBLE |
| `cart_to_purchase_rate` | DOUBLE |
| `conversion_rate` | DOUBLE |

### `gold.funnel_by_category`
Owner TV3 | Grain: Snapshot × nguồn × cohort ngày × category | Key: run_id, source_id, session_date, category_code | Location: `${ROOT}/tables/gold/funnel_by_category`

| Field | SQL type |
|---|---|
| `run_id` | STRING |
| `source_id` | STRING |
| `session_date` | DATE |
| `viewed_pairs` | BIGINT |
| `cart_after_view_pairs` | BIGINT |
| `purchased_after_cart_pairs` | BIGINT |
| `direct_purchase_pairs` | BIGINT |
| `view_to_cart_rate` | DOUBLE |
| `cart_to_purchase_rate` | DOUBLE |
| `conversion_rate` | DOUBLE |
| `category_code` | STRING |

### `gold.cart_abandonment`
Owner TV3 | Grain: Snapshot × nguồn × cohort ngày × category | Key: run_id, source_id, session_date, category_code | Location: `${ROOT}/tables/gold/cart_abandonment`

| Field | SQL type |
|---|---|
| `run_id` | STRING |
| `source_id` | STRING |
| `session_date` | DATE |
| `category_code` | STRING |
| `cart_pairs` | BIGINT |
| `purchased_after_any_cart_pairs` | BIGINT |
| `abandoned_pairs` | BIGINT |
| `remove_pairs` | BIGINT |
| `abandonment_rate` | DOUBLE |

### `gold.product_performance`
Owner TV3 | Grain: Snapshot × nguồn × cohort ngày × product | Key: run_id, source_id, session_date, product_key | Location: `${ROOT}/tables/gold/product_performance`

| Field | SQL type |
|---|---|
| `run_id` | STRING |
| `source_id` | STRING |
| `session_date` | DATE |
| `viewed_pairs` | BIGINT |
| `cart_after_view_pairs` | BIGINT |
| `purchased_after_cart_pairs` | BIGINT |
| `direct_purchase_pairs` | BIGINT |
| `view_to_cart_rate` | DOUBLE |
| `cart_to_purchase_rate` | DOUBLE |
| `conversion_rate` | DOUBLE |
| `product_key` | STRING |
| `category_code` | STRING |
| `brand` | STRING |
| `category_conversion_rate` | DOUBLE |
| `conversion_gap` | DOUBLE |
| `is_low_conversion` | BOOLEAN |

### `gold.customer_journey`
Owner TV3 | Grain: Snapshot × nguồn × chuyển tiếp | Key: run_id, source_id, from_event, to_event | Location: `${ROOT}/tables/gold/customer_journey`

| Field | SQL type |
|---|---|
| `run_id` | STRING |
| `source_id` | STRING |
| `from_event` | STRING |
| `to_event` | STRING |
| `transition_count` | BIGINT |

### `gold.hourly_behavior`
Owner TV3 | Grain: Snapshot × nguồn × ngày event × giờ UTC × type | Key: run_id, source_id, event_date, hour_of_day, event_type | Location: `${ROOT}/tables/gold/hourly_behavior`

| Field | SQL type |
|---|---|
| `run_id` | STRING |
| `source_id` | STRING |
| `event_date` | DATE |
| `hour_of_day` | INT |
| `event_type` | STRING |
| `event_count` | BIGINT |
| `distinct_sessions` | BIGINT |
| `missing_session_events` | BIGINT |

### `gold.purchase_features`
Owner TV4 | Grain: phiên × cutoff × policy (policy mã hóa T) | Key: feature_id | Location: `${ROOT}/tables/gold/purchase_features`

| Field | SQL type |
|---|---|
| `feature_id` | STRING |
| `session_key` | STRING |
| `source_id` | STRING |
| `session_start` | TIMESTAMP |
| `session_end` | TIMESTAMP |
| `observation_time` | TIMESTAMP |
| `observation_interaction_count` | INT |
| `split` | STRING |
| `view_count` | DOUBLE |
| `unique_viewed_product_count` | DOUBLE |
| `observed_duration_minutes` | DOUBLE |
| `view_rate_per_minute` | DOUBLE |
| `max_product_popularity` | DOUBLE |
| `min_product_popularity` | DOUBLE |
| `mean_observed_view_dwell_minutes` | DOUBLE |
| `unique_viewed_category_count` | DOUBLE |
| `session_start_hour_utc` | DOUBLE |
| `session_start_day_of_week` | DOUBLE |
| `is_weekend` | DOUBLE |
| `session_start_day_of_year` | DOUBLE |
| `cart_event_count` | DOUBLE |
| `remove_from_cart_event_count` | DOUBLE |
| `label` | INT |
| `label_exclusion_reason` | STRING |
| `policy_version` | STRING |
| `is_current` | BOOLEAN |
| `updated_batch_id` | STRING |
| `feature_updated_at` | TIMESTAMP |

### `gold.purchase_predictions`
Owner TV4 | Grain: Một feature × model | Key: feature_id, model_version | Location: `${ROOT}/tables/gold/purchase_predictions`

| Field | SQL type |
|---|---|
| `feature_id` | STRING |
| `session_key` | STRING |
| `source_id` | STRING |
| `observation_time` | TIMESTAMP |
| `model_version` | STRING |
| `probability` | DOUBLE |
| `prediction` | INT |
| `scored_at` | TIMESTAMP |
| `batch_id` | STRING |

### `gold.ml_evaluation`
Owner TV4 | Grain: Một model × split | Key: model_version, split | Location: `${ROOT}/tables/gold/ml_evaluation`

| Field | SQL type |
|---|---|
| `model_version` | STRING |
| `split` | STRING |
| `eligible_count` | BIGINT |
| `positive_count` | BIGINT |
| `threshold` | DOUBLE |
| `precision` | DOUBLE |
| `recall` | DOUBLE |
| `f1` | DOUBLE |
| `roc_auc` | DOUBLE |
| `pr_auc` | DOUBLE |
| `training_seconds` | DOUBLE |
| `evaluated_at` | TIMESTAMP |

### `gold.model_registry`
Owner TV4 | Grain: Một model artifact/version | Key: model_version | Location: `${ROOT}/tables/gold/model_registry`

| Field | SQL type |
|---|---|
| `model_version` | STRING |
| `source_id` | STRING |
| `model_type` | STRING |
| `policy_version` | STRING |
| `feature_schema_hash` | STRING |
| `training_snapshot` | STRING |
| `model_uri` | STRING |
| `threshold` | DOUBLE |
| `trained_at` | TIMESTAMP |
| `status` | STRING |

### `gold.pipeline_health`
Owner TV2 | Grain: Một run × step | Key: run_id, step | Location: `${ROOT}/tables/gold/pipeline_health`

| Field | SQL type |
|---|---|
| `run_id` | STRING |
| `batch_id` | STRING |
| `source_id` | STRING |
| `step` | STRING |
| `status` | STRING |
| `input_records` | BIGINT |
| `valid_records` | BIGINT |
| `invalid_records` | BIGINT |
| `processing_seconds` | DOUBLE |
| `last_event_time` | TIMESTAMP |
| `last_ingested_at` | TIMESTAMP |
| `started_at` | TIMESTAMP |
| `finished_at` | TIMESTAMP |
| `message` | STRING |

### `gold.publish_state`
Owner TV2 | Grain: Một publication pointer; business | Key: stream_name | Location: `${ROOT}/tables/gold/publish_state`

| Field | SQL type |
|---|---|
| `stream_name` | STRING |
| `run_id` | STRING |
| `published_at` | TIMESTAMP |

