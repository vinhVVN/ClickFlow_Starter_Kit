# Báo cáo ML16 — Kiểm thử cuối và xác minh chỉ số ML

## Cập nhật 27/12/2026 — bộ nghiệm thu ML15–ML16

- Module hiện hành là `machine_learning/validation.py`; bổ sung chặn NULL/NaN/Infinity, session trùng, metadata/threshold sai, thiếu prediction và stale score.
- `machine_learning/jobs/verify_ml16.py` audit read-only trên Delta versions đã pin, kiểm tra artifact f14/RF, prefix/split/label từ Silver, SQL confusion matrix và metric cùng training feature version. Thiếu lineage/retry evidence trả BLOCKED (exit 2), lỗi thực trả FAIL (exit 1).
- `machine_learning/jobs/run_ml16_fixtures.py` chạy oracle T11/T12 và Delta MERGE/view retry/freshness trong namespace `_smoke` riêng, dùng được trên YARN.
- [Runbook](../../dashboard/ML15_ML16_RUNBOOK.md) mô tả lệnh đầy đủ, expected và cách thu evidence. [Kết quả phiên 27/12](../../results/ml15_ml16/README.md) phân biệt kết quả local với cluster.
- Người dùng xác nhận chạy cluster trong VM Master. Workspace hiện tại là máy host; chưa có đường kết nối VM được xác định, chưa triển khai Superset hoặc nghiệm thu dữ liệu thật từ phiên này.

Phần dưới là hồ sơ lịch sử ngày 21/12, không phải trạng thái nghiệm thu mới.

**Ngày báo cáo:** 21/12/2026  
**Phạm vi:** EPP v4 Cosmetics, production T=5  
**Mục tiêu:** chặn leakage, sai feature, sai model version và prediction không hợp lệ trước khi nghiệm thu ML.

## 1. Kết luận quản lý

ML16 đã hoàn thành bộ kiểm tra kỹ thuật local cho các invariant quan trọng của EPP:

- Feature đúng schema và đúng T production.
- Feature không trùng khóa.
- Purchase tại hoặc trước cutoff bị phát hiện là leakage.
- Prediction tham chiếu đúng feature.
- Prediction dùng đúng model version.
- Probability và prediction nằm trong miền hợp lệ.

Kết quả local:

~~~text
2/2 tests PASS
16.625 giây
exit code 0
~~~

Kết luận hiện tại:

~~~text
PASS   Kiểm thử invariant trên local fixture
PENDING   Kiểm thử dữ liệu thật trên YARN/Delta
~~~

ML16 chưa được tuyên bố nghiệm thu production vì chưa chạy trên Gold và prediction thật.

## 2. Phạm vi kiểm thử

File validation:

~~~text
machine_learning/epp_validation.py
~~~

File test:

~~~text
tests/integration/test_ml16_epp_validation.py
~~~

ML16 kiểm tra bốn nhóm rủi ro:

1. Feature integrity.
2. Leakage và temporal correctness.
3. Prediction integrity.
4. Model/policy consistency.

## 3. Các kiểm tra đã triển khai

### 3.1. Feature integrity

Hàm validate_features kiểm tra:

- Đủ 14 cột f14.
- Có feature_id, session_key, source_id, split và label.
- source_id đúng là cosmetics.
- observation_interaction_count đúng T production.
- feature_id và session_key không NULL.
- feature_id không trùng.
- split chỉ thuộc train, validation hoặc test.

Nếu có lỗi, validation fail ngay và không cho dữ liệu đi tiếp.

### 3.2. Leakage

Hàm validate_no_purchase_leakage nối event purchase với mapping event-session và so sánh purchase_time với observation_time.

Điều kiện bị từ chối:

~~~text
purchase_time <= observation_time
~~~

Điều này đảm bảo purchase xảy ra tại hoặc trước cutoff không được dùng để tạo feature hoặc label hợp lệ.

Test local đã tạo purchase đúng tại cutoff và xác nhận hệ thống phát hiện lỗi leakage.

### 3.3. Prediction integrity

Hàm validate_predictions kiểm tra:

- Có đủ feature_id, session_key, model_version, probability và prediction.
- Tất cả prediction dùng đúng model version đang chạy.
- Grain prediction duy nhất theo feature_id và model_version.
- Probability không NULL và nằm trong [0,1].
- prediction chỉ có giá trị 0 hoặc 1.
- Mọi feature_id trong prediction đều tồn tại trong feature Gold.

### 3.4. Tính nhất quán model/policy/T

Khi đưa vào cluster, validation phải đối chiếu:

~~~text
feature.policy_version
registry.policy_version
prediction.model_version
observation_interaction_count
feature_schema_hash
~~~

Các giá trị phải cùng một policy và T. Model T=5 không được score feature T=6.

## 4. Kết quả test local

Môi trường:

~~~text
Spark 3.5.7
Java 11
Python 3.11.17
Spark local[2]
Timezone UTC
~~~

Kết quả:

| Test | Nội dung | Kết quả |
|---|---|---|
| Feature integrity + prediction keys | Kiểm tra Gold feature T=5 và prediction tham chiếu đúng key/model | PASS |
| Purchase leakage | Purchase tại cutoff phải bị từ chối | PASS |

Log:

~~~text
runtime/epp_cosmetics/checks/ml16_epp_local_20261221.log
~~~

Kiểm tra source:

~~~text
py_compile: PASS
git diff --check: PASS
~~~

## 5. Các kiểm tra cần chạy trên cluster

Local fixture chưa đủ để nghiệm thu production. Khi có Gold thật, cần chạy thêm:

### Feature và split

~~~sql
SELECT observation_interaction_count, COUNT(*)
FROM gold.purchase_features
GROUP BY observation_interaction_count;

SELECT split, COUNT(*)
FROM gold.purchase_features
GROUP BY split;

SELECT COUNT(*), COUNT(DISTINCT feature_id)
FROM gold.purchase_features;
~~~

Kỳ vọng:

- Production chỉ có T đã khóa.
- Split chỉ có train/validation/test.
- COUNT bằng COUNT DISTINCT feature_id.

### Prediction key

~~~sql
SELECT feature_id, model_version, COUNT(*)
FROM gold.purchase_predictions
GROUP BY feature_id, model_version
HAVING COUNT(*) > 1;
~~~

Kỳ vọng: không có dòng nào.

### Registry consistency

~~~sql
SELECT source_id, policy_version, status, COUNT(*)
FROM gold.model_registry
GROUP BY source_id, policy_version, status;
~~~

Kỳ vọng: mỗi source/policy chỉ có một model ACTIVE.

### Rerun

Chạy lại cùng batch và kiểm tra:

~~~sql
SELECT COUNT(*), COUNT(DISTINCT feature_id)
FROM gold.purchase_features;

SELECT COUNT(*), COUNT(DISTINCT feature_id, model_version)
FROM gold.purchase_predictions;
~~~

Kỳ vọng: số dòng không tăng sau rerun.

## 6. Tiêu chí nghiệm thu ML16

ML16 đạt production khi:

1. Không có leakage trong toàn bộ feature Gold.
2. Feature đúng source, policy, T và schema hash.
3. Temporal split không bị chồng lấn.
4. feature_id duy nhất.
5. Prediction key duy nhất theo feature_id/model_version.
6. Probability hợp lệ.
7. Prediction chỉ tham chiếu feature tồn tại.
8. Registry có đúng một model ACTIVE.
9. Model version/policy/T nhất quán giữa registry, feature và prediction.
10. Rerun không tạo dòng trùng.
11. Có log expected/actual cho từng test case.
12. Các truy vấn kiểm tra chạy được trên Spark SQL cluster.

## 7. Trạng thái, rủi ro và giới hạn

Đã hoàn thành:

- Validation module.
- Local tests.
- Leakage check.
- Feature key check.
- Prediction key check.
- Báo cáo và log local.

Chưa thực hiện:

- Kiểm tra trên YARN.
- Kiểm tra Gold thật.
- Kiểm tra Delta MERGE thật.
- Kiểm tra prediction batch thật.
- Đối soát model registry thật.
- Đo số liệu production và hiệu năng.

Vì vậy, ML16 hiện có trạng thái:

~~~text
Implementation: PASS
Local validation: PASS
Production validation: PENDING
~~~

## 8. Bàn giao

ML16 bàn giao cho ML17:

- Validation module.
- Test suite.
- Log local.
- Danh sách SQL kiểm tra cluster.
- Tiêu chí nghiệm thu production.
- Danh sách giới hạn còn lại.

ML17 sẽ dùng các kết quả này để hoàn thiện báo cáo cuối, hướng dẫn chạy và checklist demo.

