# ANA03 · Mô hình vật lý và khóa

Theo contracts/tables.json v1.0. Bảng Delta external đặt tại `${ROOT}/tables/<database>/<table>`. DDL mặc định nullable. Job kiểm tra khóa bắt buộc, duy nhất và đối soát số dòng. Không tạo gold.customer_metrics hay bảng managed riêng.

```mermaid
erDiagram
    FACT_SESSIONS o|--|{ FACT_EVENTS : "theo khóa gốc"
    DIM_PRODUCTS ||--o{ FACT_EVENTS : "product_key"
    FACT_SESSIONS ||--|{ FACT_SESSION_PRODUCTS : "session_key"
    DIM_PRODUCTS ||--o{ FACT_SESSION_PRODUCTS : "product_key"
    FACT_SESSIONS {
        string session_key PK
        string user_key
        boolean is_finalized
    }
    FACT_SESSION_PRODUCTS {
        string session_key PK,FK
        string product_key PK,FK
        boolean has_ordered_funnel
    }
    DIM_PRODUCTS {
        string product_key PK
        bigint product_id
    }
```

Mỗi sự kiện có tối đa một phiên do có thể thiếu mã. Một phiên có nhiều cặp sản phẩm. Không nối hai bảng chi tiết chỉ bằng source_id. Sáu bảng Gold là các tổng hợp theo snapshot, không phải các chiều của fact_sessions.

| Bảng | Số cột | Khóa duy nhất |
|---|---:|---|
| silver.fact_sessions | 17 | session_key |
| silver.fact_session_products | 17 | session_key, product_key |
| silver.dim_products | 8 | product_key |
| gold.funnel_daily | 10 | run_id, source_id, session_date |
| gold.funnel_by_category | 11 | run_id, source_id, session_date, category_code |
| gold.cart_abandonment | 9 | run_id, source_id, session_date, category_code |
| gold.product_performance | 16 | run_id, source_id, session_date, product_key |
| gold.customer_journey | 5 | run_id, source_id, from_event, to_event |
| gold.hourly_behavior | 8 | run_id, source_id, event_date, hour_of_day, event_type |

## silver.fact_sessions

Một phiên gốc có source/user/session

`session_key STRING` · `source_id STRING` · `user_key STRING` · `session_start TIMESTAMP` · `session_end TIMESTAMP` · `session_date DATE` · `duration_seconds BIGINT` · `event_count BIGINT` · `view_count BIGINT` · `cart_count BIGINT` · `remove_count BIGINT` · `purchase_count BIGINT` · `unique_products BIGINT` · `has_purchase BOOLEAN` · `is_finalized BOOLEAN` · `is_censored BOOLEAN` · `updated_batch_id STRING`

## silver.fact_session_products

Một cặp phiên–sản phẩm

`session_key STRING` · `product_key STRING` · `source_id STRING` · `session_date DATE` · `first_view_time TIMESTAMP` · `first_cart_time TIMESTAMP` · `first_cart_after_view_time TIMESTAMP` · `first_purchase_after_cart_time TIMESTAMP` · `first_purchase_after_any_cart_time TIMESTAMP` · `view_count BIGINT` · `cart_count BIGINT` · `remove_count BIGINT` · `purchase_count BIGINT` · `has_ordered_view_cart BOOLEAN` · `has_ordered_funnel BOOLEAN` · `is_finalized BOOLEAN` · `updated_batch_id STRING`

## silver.dim_products

Một sản phẩm trong một nguồn

`product_key STRING` · `source_id STRING` · `product_id BIGINT` · `category_id BIGINT` · `category_code STRING` · `brand STRING` · `metadata_event_time TIMESTAMP` · `updated_batch_id STRING`

## gold.funnel_daily

Một snapshot × nguồn × cohort ngày

`run_id STRING` · `source_id STRING` · `session_date DATE` · `viewed_pairs BIGINT` · `cart_after_view_pairs BIGINT` · `purchased_after_cart_pairs BIGINT` · `direct_purchase_pairs BIGINT` · `view_to_cart_rate DOUBLE` · `cart_to_purchase_rate DOUBLE` · `conversion_rate DOUBLE`

## gold.funnel_by_category

Snapshot × nguồn × cohort ngày × category

`run_id STRING` · `source_id STRING` · `session_date DATE` · `viewed_pairs BIGINT` · `cart_after_view_pairs BIGINT` · `purchased_after_cart_pairs BIGINT` · `direct_purchase_pairs BIGINT` · `view_to_cart_rate DOUBLE` · `cart_to_purchase_rate DOUBLE` · `conversion_rate DOUBLE` · `category_code STRING`

## gold.cart_abandonment

Snapshot × nguồn × cohort ngày × category

`run_id STRING` · `source_id STRING` · `session_date DATE` · `category_code STRING` · `cart_pairs BIGINT` · `purchased_after_any_cart_pairs BIGINT` · `abandoned_pairs BIGINT` · `remove_pairs BIGINT` · `abandonment_rate DOUBLE`

## gold.product_performance

Snapshot × nguồn × cohort ngày × product

`run_id STRING` · `source_id STRING` · `session_date DATE` · `viewed_pairs BIGINT` · `cart_after_view_pairs BIGINT` · `purchased_after_cart_pairs BIGINT` · `direct_purchase_pairs BIGINT` · `view_to_cart_rate DOUBLE` · `cart_to_purchase_rate DOUBLE` · `conversion_rate DOUBLE` · `product_key STRING` · `category_code STRING` · `brand STRING` · `category_conversion_rate DOUBLE` · `conversion_gap DOUBLE` · `is_low_conversion BOOLEAN`

## gold.customer_journey

Snapshot × nguồn × chuyển tiếp

`run_id STRING` · `source_id STRING` · `from_event STRING` · `to_event STRING` · `transition_count BIGINT`

## gold.hourly_behavior

Snapshot × nguồn × ngày event × giờ UTC × type

`run_id STRING` · `source_id STRING` · `event_date DATE` · `hour_of_day INT` · `event_type STRING` · `event_count BIGINT` · `distinct_sessions BIGINT` · `missing_session_events BIGINT`
