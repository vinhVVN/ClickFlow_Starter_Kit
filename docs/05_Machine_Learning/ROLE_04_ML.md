# TV4 — Hướng dẫn Machine Learning
**Bộ 05 / ML & Feature Engineer · Owner TV4 · 15–27/12/2026**

## 1. Nhiệm vụ và kết quả cuối
Bạn sở hữu toàn bộ phần ML (30% theo giảng viên) từ đặc trưng, nhãn, huấn luyện, đánh giá đến inference ghi lại Lakehouse. Bài toán cố định: Early Purchase Intention Prediction, dự đoán một phiên sẽ có purchase sau 3 tương tác đầu tiên, trước khi mua. Không xây dựng chatbot, recommendation hay deep learning ngoài phạm vi. ML dùng dữ liệu đã chuẩn hóa, không export CSV/huấn luyện độc lập.

| Mốc | Công việc / bàn giao |
|---|---|
| 15–16/12 | ML01–03: đọc nghiên cứu, cutoff, label, feature schema, tiêu chí đánh giá. |
| 17–19/12 | ML04–06: feature/label pipeline, temporal split, leakage test local. |
| 20–22/12 | ML07–09: constant baseline, Logistic Regression, Random Forest; class imbalance. |
| 23–24/12 | ML10–14: đánh giá, full features, model version, inference ghi Delta. |
| 25–26/12 | ML15–16: Superset ML, test inference/retry/leakage, benchmark và kết quả test. |
| 27/12 | ML17: báo cáo, code, model artifact, demo. |

![Mô hình dự đoán sớm](../../assets/ml_cutoff.png)

Đầu vào: `silver.fact_events`, `silver.fact_sessions`, source progress; đầu ra `gold.purchase_features`, `gold.purchase_predictions`, `gold.ml_evaluation`, `gold.model_registry`. Model artifact trên HDFS. Dùng `pyspark.ml` DataFrame API. Tập Cosmetics phục vụ phân tích đa nguồn; huấn luyện chính Multi-category, không giả định generalization giữa cửa hàng.

<!-- PAGE -->
## 2. ML01–06 — định nghĩa dữ liệu đúng (15–19/12)
Đọc Esmeli et al., *Towards early purchase intention prediction in online session based retailing systems* (Electronic Markets 2021, DOI 10.1007/s12525-020-00448-x) và *Shopper intent prediction from clickstream e-commerce data with minimal browsing information* (Scientific Reports 2020, DOI 10.1038/s41598-020-73622-y). Tham khảo phương pháp tạo đặc trưng sớm, không sao chép kết quả hoặc giả nhận đóng góp của tác giả. Đóng góp nhóm là tích hợp Lakehouse, phân tán và đánh giá trên REES46.

**Observation:** với session_key gốc hợp lệ, lấy đúng 3 tương tác đầu tiên theo thời gian. Nếu chưa đủ 3 thì không tạo feature đủ điều kiện; nếu purchase trước hoặc tại cutoff thì không dự đoán (đã xảy ra mục tiêu). Khi timestamp bằng nhau quanh ranh giới thứ 3 và thứ 4, loại case mơ hồ khỏi MVP; thống kê coverage. Không tự sắp xếp bằng event_id để tuyên bố thứ tự thật. Ghi `observation_time`, `feature_id` ổn định hash session + observation_time + policy_version (v1). Nếu late event làm thay đổi top 3, invalidate feature/prediction cũ theo session, cập nhật feature hiện hành; không đếm trùng. Không dùng dữ liệu sau cutoff.

**Label:** với phiên đủ coverage và finalized (theo TV3 + source progress): label=1 nếu purchase có event_time > cutoff trong cùng phiên; label=0 nếu không có. Nếu phiên còn mở/thiếu biên dữ liệu, label NULL (được score nhưng không train/eval). Không dùng `has_purchase`, final duration, final counts, label hay future category vào feature. Feature sử dụng category/price quan sát ở event prefix, không dùng dimension tương lai. Không lấy session tổng hợp toàn phiên làm feature; chỉ dùng để xác định eligibility/label/split. Không coi tất cả session thiếu purchase là negative khi chưa hết quan sát.

| Feature | Cách tính từ prefix 3 sự kiện |
|---|---|
| view_count, cart_count, remove_count | Count theo event_type. |
| unique_products, unique_categories | Distinct khóa/nhãn category quan sát. |
| elapsed_seconds | cutoff - first event time. |
| avg_viewed_price, max_viewed_price | Giá hợp lệ của view; thiếu thì NULL + impute từ train. |
| repeat_view_count | view_count - distinct sản phẩm đã view. |
| hour_of_day | UTC tại cutoff. |
| source_id | Có trong metadata; P0 train một nguồn, không dùng làm feature dự đoán. |

Tạo `machine_learning/features.py` đọc Silver và `labels.py` tính nhãn từ future chỉ sau cutoff; ghi schema đúng. Test fixture ML riêng trong tests/fixtures/ml_events.csv + oracle. Tạo unit test sửa/xóa future event không thay đổi vector feature, chỉ thay label. Đếm eligible, skipped, tied, unknown label; in phân bố lớp.

<!-- PAGE -->
## 3. ML06–10 — huấn luyện và đánh giá (19–23/12)
Temporal split cho Multi-category (UTC): train 01–20/10, val 21–26/10, test 27–31/10. Chọn session theo observation và toàn khoảng phiên (session_start đến session_end + khoảng closure) nằm trong partition; loại phiên cắt ranh giới hoặc censored. Không để một session nằm cả train/test, không random split event. Split khác nguồn cần thiết kế riêng. Tập test giữ kín để đánh giá cuối, không chọn mô hình/ngưỡng bằng test. Label chỉ có khi coverage đủ. Nếu ingest lần đầu chỉ tới ngày 20, chưa thể đánh giá val/test; chạy training độc lập sau khi đã có dữ liệu đến cuối tháng, trong development dùng split demo riêng ghi rõ.

![Temporal split](../../assets/ml_split.png)

1. Baseline constant: dự đoán class đa số hoặc probability tỷ lệ mua train. Accuracy không đủ; báo class prevalence.
2. Spark ML Pipeline: `Imputer` (numeric nullable fit train; nếu cả cột null loại/điền theo quy tắc), VectorAssembler; StandardScaler optional với LR (fit train), LogisticRegression. `weightCol` nếu thử cân bằng, chỉ tính weight trên train, không làm thay đổi test distribution. RF dùng vector, numTrees/maxDepth nhỏ trước (ví dụ 30, 5; ứng viên), random seed 42. Không CV grid quá lớn trên cluster 4 laptop. Ưu tiên train LR/RF đủ chạy, tuning nhỏ trên val.
3. `BinaryClassificationEvaluator(metricName='areaUnderPR')` và areaUnderROC; confusion matrix từ threshold trên val (chọn F1/precision-recall theo mục tiêu rồi freeze); Spark ML probability là score chưa chắc calibration. Test cùng tập và threshold đã chọn. Báo PR-AUC, ROC-AUC, precision, recall, F1, training seconds, row counts. Mẫu số 0 → giải thích/NULL, không bịa. `predict()` không dùng label trong vector.
4. Không claim RF tốt hơn khi chưa đo. Nếu model thấp, giải thích prefix ngắn, missing price, imbalance hoặc phân phối thay đổi theo thời gian; thử thêm feature hợp lệ và đánh giá đúng. Không sử dụng future, test hoặc lặp chỉnh test để đạt số đẹp.

**Nghiệm thu:** kết quả fit/eval trên cùng temporal split; không overlap session, label/prefix test pass; lưu metrics thật vào `gold.ml_evaluation` và results. Lưu version dataset/Delta input, params, cutoff policy, split boundaries, seed, threshold.

<!-- PAGE -->
## 4. ML11–15 — model registry và inference (23–25/12)
ML huấn luyện là workflow riêng có thể tốn thời gian; Airflow batch thường chỉ tạo feature và inference bằng model đã được duyệt. Không train lại mỗi 5 phút. `machine_learning/train.py` tạo candidate model và evaluate, lưu `PipelineModel` đầy đủ (bao gồm imputer/assembler/scaler) tại `hdfs://clickflow-master:9000/clickflow/models/<model_version>`; version unique theo run và config, không overwrite model active. Ghi `gold.model_registry` model_type, feature_policy, trained_at, training snapshot, model_uri, threshold, status. Chỉ 1 model ACTIVE theo source/policy (TV4 chịu trách nhiệm). Đổi model cần ghi lại và rerun scoring nếu phù hợp. Truy vấn model_version trước scoring, kiểm tra schema hash/policy.

**Feature pipeline:** đọc batch affected sessions từ Silver, tạo features cho current observation. `gold.purchase_features` merge key feature_id, `is_current` và `label` có thể cập nhật (không lưu cả future vào vector); nếu observation thay đổi mark old is_current=false. Train chỉ finalized labels. Inference chỉ feature is_current & eligible đúng policy, model active, label không phải input; dùng current event prefix, không cần chờ finalized. Ghi `gold.purchase_predictions` key feature_id + model_version, probability, prediction, scored_at, batch_id; merge idempotent, retry không append trùng. Không scoring Cosmetics nếu model train Multi. Model không tồn tại → log ML_NOT_READY, business vẫn publish; ML bắt buộc trước nghiệm thu.

```bash
bash scripts/submit.sh cluster machine_learning/train.py \
  --batch-id train_001
bash scripts/submit.sh cluster machine_learning/predict.py \
  --batch-id <real_batch_id>
```
Câu lệnh là giao diện phải triển khai, train là run riêng; script starter chưa chứa thuật toán production. Sử dụng Delta tables qua Spark, không export features.csv. TV2 gọi `features.py`/`predict.py` trong DAG khi integration sẵn. TV3 dùng views ML lọc model ACTIVE và feature current; chỉ hiển thị prediction có kết quả thực. Dashboard có số phiên score, phân bố probability/threshold, metric validation/test và model version. Không hiển thị PII; user_id giả danh vẫn không phát tán vô ích.

**Nghiệm thu:** mở SQL Lab `SELECT * FROM gold.v_purchase_predictions LIMIT 10`, xác nhận model version và batch; nạp batch mới, feature mới/cập nhật, prediction ghi lại, Superset đọc trực tiếp. Nếu demo test đã kết thúc, nói rõ replay offline prediction, không phải dự báo live. Label đến muộn chỉ cập nhật đánh giá offline, không sửa feature bằng future.

<!-- PAGE -->
## 5. ML16–17 — kiểm thử, báo cáo và prompt
| Test | Kết quả mong đợi |
|---|---|
| T11 | Sửa future event chỉ đổi label; vector prefix không đổi. Purchase trước cutoff → ineligible. |
| T12 | Session không chồng train/val/test, feature transforms fit train, test chỉ dùng cuối. |
| T13 | Feature/prediction từ Delta, model URI đọc được, ghi prediction key unique. |
| ML boundary | Tied cutoff, missing session, <3 events, unfinished session, late events; kiểm tra riêng. |
| EXP04 | Constant vs LR vs RF: PR-AUC, ROC-AUC, F1, precision, recall, time, prevalence. |

Tính precision=TP/(TP+FP), recall=TP/(TP+FN), F1=2PR/(P+R). PR-AUC có ý nghĩa khi lớp mua ít; báo metric trên cùng split, số mẫu eligible và class count. Inference throughput = số phiên score / giây, không so speed với model khác nếu cấu hình khác. Lưu data lineage, model artifact path/params, metric, test script, Spark app ID. Không ghi benchmark giả.

Chương báo cáo ML: phát biểu bài toán, nghiên cứu tham khảo, quy tắc cutoff và label, feature engineering phân tán, split & leakage, baseline/LR/RF, kết quả, inference vào Gold, hạn chế. Đảm bảo giảng viên thấy đây là consumption của Lakehouse, không phải bài AI tách rời. Chủ động chạy local fixture khi cluster chưa sẵn; sau ngày 19 chuyển config. Nếu RF quá tốn tài nguyên, giảm depth/trees có căn cứ, giữ baseline và báo thời gian; không đổi thành mô hình nặng khác.

Sản phẩm: `machine_learning/features.py`, labels.py, split_dataset.py, train.py, evaluate.py, predict.py; tests, model version, gold tables và Dashboard ML; README cách train và score. Cả nhóm dùng chung SparkSession. Ghi báo cáo song song, không chờ train xong.

## 6. Prompt riêng cho AI
Tôi là TV4. Đọc PROJECT_MASTER, DATA_CONTRACT, INTEGRATION_GUIDE, TECH_STACK, AI_INSTRUCTIONS và ROLE_04_ML. Hướng dẫn ML01–17 từng bước: dự đoán sau 3 event trước purchase, feature prefix, label finalized, temporal split và leak tests. Dùng PySpark ML DataFrame API, constant/LR/RF; không export CSV. Model lưu HDFS, features/predictions/evaluation/registry ghi Delta, Superset đọc view. Mỗi task có file, code, kết quả mong đợi, test, commit. Không tự chuyển sang recommendation hoặc sử dụng future features. Khi chưa có model, business pipeline chạy độc lập, tôi phải hoàn thành inference trước demo.
