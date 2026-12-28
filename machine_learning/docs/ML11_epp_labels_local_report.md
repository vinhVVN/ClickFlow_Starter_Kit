# Báo cáo ML11 — Tích hợp Feature Engineering EPP v4 với Lakehouse

**Ngày cập nhật:** 21/12/2026  
**Phạm vi:** TV4 — EPP Cosmetics  
**Flow:** notebook EPP v4, 14 đặc trưng, daily causal popularity, RandomForest  
**Nguồn:** silver.fact_events, silver.fact_sessions, silver.source_progress  
**Trạng thái:** implementation và local validation đã hoàn thành; cluster/Delta thật chưa nghiệm thu.

## 1. Mục tiêu và luồng xử lý

ML11 chuyển flow notebook Pandas sang PySpark, không chia lại session:

~~~text
Silver events/sessions
  → TV3 event-session adapter
  → time split + coverage
  → daily causal popularity
  → prefix T=2..8
  → 14 feature f14
  → purchase label
  → tuning chọn T
  → Gold production chỉ ghi T đã khóa (mặc định T=5)
~~~

## 2. Thành phần đã triển khai

### Adapter TV3

File: machine_learning/epp_session_adapter.py

Hàm build_event_sessions(events, sessions) tạo mapping event_id → session_key theo:

~~~text
sha2(to_json(array(source_id, user_id, trim(user_session))), 256)
~~~

Adapter kiểm tra UTC, khóa trùng, session_missing, session không tồn tại và khác source. Event thiếu session không được tự gán; adapter không tạo hoặc sửa session.

### Pipeline EPP

File: machine_learning/epp_pipeline.py

build_epp_dataset() chạy:

1. assign_session_split: split theo thời gian và closure 30 phút.
2. build_daily_popularity: chỉ dùng lịch sử trước ngày session.
3. build_prefixes: cutoff T=2..8, loại purchase trước/tại cutoff và tie không xác định.
4. build_features: tính f14.
5. attach_purchase_labels: gắn label sau cutoff khi session đủ coverage/finalized.

Pipeline dùng Spark DataFrame API, không chuyển toàn bộ dữ liệu về driver và không đọc CSV.

### 14 feature f14

~~~text
view_count
unique_viewed_product_count
observed_duration_minutes
view_rate_per_minute
max_product_popularity
min_product_popularity
mean_observed_view_dwell_minutes
unique_viewed_category_count
session_start_hour_utc
session_start_day_of_week
is_weekend
session_start_day_of_year
cart_event_count
remove_from_cart_event_count
~~~

Feature chỉ dùng prefix trước hoặc tại cutoff; purchase tương lai không đi vào vector.

### Label

Session hợp lệ có purchase sau cutoff nhận label=1; session hợp lệ không purchase nhận label=0. Thiếu coverage, censored, chưa finalized hoặc mapping thiếu nhận label=NULL kèm lý do. Purchase trước/tại cutoff làm pipeline fail để tạo lại prefix.

### Entrypoint đọc Silver

File: machine_learning/jobs/run_epp_features.py

Đọc trực tiếp:

~~~python
spark.table("silver.fact_events")
spark.table("silver.fact_sessions")
spark.table("silver.source_progress")
~~~

Job in event count, session count, mapped event count, feature count, audit count, audit theo status và popularity count.

### Writer Delta Gold

Files: machine_learning/epp_gold_writer.py, machine_learning/jobs/build_purchase_features.py.

Writer lọc một T production, tạo feature_id bằng sha2(to_json(array(session_key, T, policy_version)), 256), thêm policy_version/is_current/updated_batch_id, kiểm tra duplicate, tự tạo bảng Delta nếu target chưa tồn tại và dùng DeltaTable.merge() theo feature_id. Không drop/overwrite bảng đang có. Rerun cùng input không tạo feature trùng.

## 3. Tuning và T production

Files: machine_learning/epp_tuning.py, machine_learning/jobs/tune_epp_t.py.

Tuning chạy RandomForest cho T=2..8, train trên train split và chọn bằng validation PR-AUC, ROC-AUC là tiêu chí phụ. Test split không được dùng để chọn T.

Output gồm observation_t, validation_pr_auc, validation_roc_auc và policy_version, ví dụ epp_v4_cosmetics_t05.

Production mặc định khóa T=5, policy_version=epp_v4_cosmetics_t05. Gold chỉ ghi T đã khóa. Nếu chọn T mới, tạo policy version mới và giữ lịch sử version cũ.

## 4. Kiểm thử local

Môi trường: Spark 3.5.7, Java 11, Python 3.11.17, Pandas 3.0.6, local[2], UTC.

| Hạng mục | Kết quả |
|---|---|
| TV3 session adapter | 2/2 test PASS |
| EPP pipeline | 1/1 test PASS |
| TV3 handoff: raw events → adapter → EPP | 1/1 test PASS |
| Python compile | PASS |
| git diff --check | PASS |

TV3 handoff đã kiểm tra 17 event mapping, loại event session_missing=true, tạo 2 session × 7 cutoff = 14 dòng, đủ f14 và label 1/0.

## 5. Cách chạy

Tuning:

~~~bash
bash scripts/submit.sh cluster \
  machine_learning/jobs/tune_epp_t.py \
  --batch-id tuning_20261221
~~~

Ghi Gold với T=5:

~~~bash
bash scripts/submit.sh cluster \
  machine_learning/jobs/build_purchase_features.py \
  --batch-id batch_20261221 \
  --observation-t 5
~~~

Kiểm tra:

~~~sql
SELECT COUNT(*), COUNT(DISTINCT feature_id)
FROM gold.purchase_features;

SELECT observation_interaction_count, COUNT(*)
FROM gold.purchase_features
GROUP BY observation_interaction_count;

SELECT policy_version, COUNT(*)
FROM gold.purchase_features
GROUP BY policy_version;
~~~

Khi production khóa T=5, bảng Gold chỉ có observation_interaction_count=5.

## 6. Tiêu chí nghiệm thu ML11

1. Job đọc được Silver thật trên cluster.
2. Mapping không có event sai source hoặc session không tồn tại.
3. Feature đúng 14 cột và grain session_key × observation_interaction_count.
4. Gold production chỉ ghi T đã khóa.
5. feature_id duy nhất.
6. Rerun cùng batch không tăng số dòng.
7. Đối soát ít nhất 5 session_key với silver.fact_events.
8. Có audit và job summary.
9. Không có CSV trung gian.
10. Không có leakage từ purchase tương lai.

## 7. Trạng thái và giới hạn

Đã hoàn thành implementation và local validation. Chưa xác minh YARN/cluster thật, Silver thật, Delta MERGE thật, retry cùng batch trên cluster, đối soát 5 session thật, hiệu năng và dung lượng production.

Kết luận chính xác: ML11 đã hoàn thành phần code và local validation; chưa hoàn thành nghiệm thu cluster production.

## 8. Bàn giao ML12

ML12 nhận gold.purchase_features, T/policy đã khóa, thứ tự 14 feature, split thời gian, batch ID và audit. ML12 tiếp tục lưu RandomForest artifact, feature schema hash, threshold, metrics và trạng thái active vào model registry.

