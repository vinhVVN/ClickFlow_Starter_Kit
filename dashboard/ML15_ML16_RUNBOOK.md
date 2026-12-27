# ML15–ML16 — chạy và nghiệm thu trong ngày 27/12/2026

Owner: TV4. Scope: Cosmetics, 14 feature, T=5, `epp_v4_cosmetics_t05`.
Superset đọc Spark Thrift → Delta; không nhập CSV. Không train/tune lại để làm đẹp metric.

## 1. Gate trước khi chạy cluster

- TV1 xác nhận endpoint và runtime đang dùng. Config hiện tại: `cf-master`, Thrift `10000`, Superset `8090`, HDFS `/lakehouse`; không dùng địa chỉ ứng viên cũ trong ROLE.
- Chốt commit và diff của workspace, một writer, khung chạy không đồng thời ingest/ML11/train. Runner pin Delta versions và kiểm tra lại cuối job; pin từng bảng không tạo transaction đa bảng.
- Thu log ML13/ML14 gốc và Delta version feature dùng khi train. `training_snapshot` hiện là batch ID, **không phải** số Delta version.
- Evidence cũ ghi coverage đến `2020-02-26 00:00:00` exclusive. Luôn lấy coverage hiện tại; không mô tả test là đủ tháng 2 khi dữ liệu chưa đủ.

Máy thực hiện cluster: Master, clone cùng commit, thư mục `$CF_PROJECT_ROOT` đã cấu hình. Không đổi host, version, schema, tài nguyên hoặc checkpoint để né lỗi; conflict cần leader/TV1 duyệt.

**Chạy bên trong VM Master**, không chạy trên máy host rồi suy ra dịch vụ VM bị lỗi:

```bash
cd "$CF_PROJECT_ROOT"
python3 scripts/check_ml15_vm.py --config configs/cluster.yaml
```

Script chỉ kiểm tra DNS/TCP và `/health`, không cần mật khẩu. Output ghi rõ hostname/IP đã phân giải và từng endpoint PASS/BLOCKED. Gửi JSON này khi cần chẩn đoán kết nối. Tên VM “Master” chưa đủ để SSH từ host; cần IP/tunnel thực tế được TV1 cung cấp.

## 2. Fixture local trước

Mục đích: phát hiện lỗi logic bằng oracle nhỏ trước khi tốn tài nguyên cluster.
Chạy từ root repo; dùng Python/Java đã được kiểm chứng ở máy local:

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export PYTHON_BIN=/home/nvbao/miniconda3/envs/cvision/bin/python
export PYSPARK_PYTHON="$PYTHON_BIN"
export SPARK_LOCAL_IP=127.0.0.1
bash scripts/test_ml15_ml16.sh
"$PYTHON_BIN" -B -m unittest discover -s tests/unit -v
"$PYTHON_BIN" -B -m unittest discover -s tests/integration -p test_ml16_epp_validation.py -v
"$PYTHON_BIN" -B -m unittest discover -s tests/integration -p test_ml16_cluster_acceptance.py -v
```

Delta fixture cần **local pin 3.3.2** (không thay JAR cluster). Nếu hai JAR đã ở `/tmp/ml16-jars` như lần kiểm tra này:

```bash
export PYSPARK_SUBMIT_ARGS='--jars /tmp/ml16-jars/delta-spark_2.12-3.3.2.jar,/tmp/ml16-jars/delta-storage-3.3.2.jar pyspark-shell'
"$PYTHON_BIN" -B -m unittest discover -s tests/integration -p test_ml16_delta_acceptance.py -v
unset PYSPARK_SUBMIT_ARGS
```

Kỳ vọng: unittest `OK`, exit 0. Các file test dùng catalog/đường dẫn fixture riêng. Local Python 3.11 không chứng minh Python 3.10/cluster đã đạt. Đọc log lỗi nếu exit khác 0, không bỏ test.

## 3. Tạo dashboard ML15 trên Superset hiện có

`dashboard/build_ml15.py` tạo 7 virtual datasets và 11 chart, chỉ dùng connection sẵn có; không tạo connection/đổi credentials. Bản cấu hình chuẩn bị được lưu tại `results/ml15_ml16/dashboard/specification.json`.

```bash
python3 dashboard/build_ml15.py
```

Khi endpoint truy cập được, lấy ID connection Spark Thrift đã dùng ở SQL Lab từ trang **Settings → Database Connections** (ID trong URL chỉnh sửa). Nhập URL, database ID và username vào biến shell; mật khẩu sẽ được hỏi riêng, không ghi trong command:

```bash
read -r -p 'Superset URL đã được TV1 duyệt: ' SUPERSET_URL
read -r -p 'Database ID của Spark Thrift: ' SUPERSET_DATABASE_ID
read -r -p 'Superset username: ' SUPERSET_USERNAME
python3 dashboard/build_ml15.py --apply --url "$SUPERSET_URL" \
  --database-id "$SUPERSET_DATABASE_ID" --username "$SUPERSET_USERNAME"
```

Script cần `requests` trong môi trường hiện có. Chưa có thì dùng venv Superset/BI đã được TV1 chuẩn bị; không nâng version chung.

Installer lưu ID từng object vào `deployment.json` để tiếp tục nếu mạng lỗi. Không xóa state rồi chạy lại: có thể tạo bản trùng. Slug đã tồn tại nhưng không có state → dừng, không ghi đè dashboard người khác. Dashboard tạo ở trạng thái draft, truy cập được bằng URL trả về. Không coi thông báo `CREATED_PENDING_SQL_UI_ACCEPTANCE` là nghiệm thu.

Các khối:

| Khối | Dataset / cách tính |
|---|---|
| Readiness và score mới nhất | `readiness`; chỉ kiểm tra tập đang hiển thị, không thay ML16 |
| Model/policy/threshold | `model_metadata`, model ACTIVE hiện tại |
| Coverage thực tế | `coverage`, từ `silver.source_progress` |
| 4 KPI | `prediction_daily`: tổng phiên, tổng dự đoán mua, tổng mua/tổng phiên, tổng probability/tổng phiên |
| Probability | `histogram`: 10 bucket 0–9, bucket 9 chứa 1.0; có bucket zero trong ngày có dữ liệu |
| Trend | Tổng phiên và dự đoán mua theo `observation_date` UTC |
| Evaluation | RF + constant baseline cùng training run, validation/test; thiếu metric giữ NULL và trạng thái thiếu |
| Label audit | Actual/predicted rate trên cùng tập có nhãn |

Filter ngày chỉ ảnh hưởng 4 KPI/histogram/trend. Filter split chỉ ảnh hưởng evaluation/audit; không gộp trung bình metrics giữa split. Metadata/coverage/readiness không bị filter. Cache timeout 0 và refresh thủ công khi đối soát.

**Nghiệm thu giao diện:** mở dashboard, kiểm tra chart không lỗi, ngày UTC, NULL hiển thị rõ, nhãn offline; thử không filter, validation, test, một khoảng ngày có dữ liệu, một khoảng rỗng. Chạy từng query có tên trong `ml15_ml_dashboard.sql` bằng SQL Lab (không chạy cả file thành một virtual dataset). Đối chiếu counts chính xác và tỷ lệ chưa làm tròn trong sai số `1e-6`.

Ví dụ đối chiếu riêng test trên view bằng SQL Lab (đối chiếu prediction scope, không phải metric evaluation của snapshot train):

```sql
SELECT COUNT(*) AS scored_sessions,
       SUM(CASE WHEN p.prediction=1 THEN 1 ELSE 0 END) AS predicted_buyers,
       AVG(p.probability) AS avg_probability
FROM gold.v_purchase_predictions p
JOIN gold.purchase_features f ON p.feature_id=f.feature_id
WHERE p.source_id='cosmetics' AND f.policy_version='epp_v4_cosmetics_t05'
  AND f.is_current=true AND f.split='test';
```

Sau kiểm tra, lưu ảnh không chứa định danh cá nhân, SQL/kết quả/filter và URL vào thư mục evidence. Installer xuất `configuration_export.json` với allowlist cấu hình; không export URI/password database. Chỉ publish dashboard sau khi kiểm tra UI/SQL đạt. Việc publish không thay quyền truy cập.

## 4. Fixture cluster trước dữ liệu thật

Spark/YARN chứng minh cùng logic chạy trên môi trường cluster; Delta fixture kiểm tra MERGE thật và view thật trong namespace mới.

```bash
cd "$CF_PROJECT_ROOT"
mkdir -p results/ml15_ml16/cluster_fixture
set -o pipefail
PYTHONPATH="$PWD" bash scripts/submit.sh cluster machine_learning/jobs/run_ml16_fixtures.py \
  --batch-id ml16_fixture_20261227 \
  2>&1 | tee results/ml15_ml16/cluster_fixture/run.txt
```

Runner dùng catalog `ml16_fixture_<uuid>` và location dưới `${storage.root}/_smoke/ml16/<batch>/`. Không drop hoặc tự dọn namespace; ghi location từ log để owner quản lý retention.

Expected: 3 tests PASS; log có `ML16_DELTA_FIXTURE_PASS`, Spark application ID, report scope `synthetic_fixture_only`. Có future mutation giữ f14/đổi label, early purchase/tie, boundary/censored, retry không đổi key/score, ACTIVE/current/freshness và late-cutoff invalidation. Không dùng fixture làm bằng chứng dữ liệu thật.

## 5. Audit read-only dữ liệu thật và metrics

```bash
mkdir -p results/ml15_ml16/ml16_before_20261227
set -o pipefail
PYTHONPATH="$PWD" bash scripts/submit.sh cluster machine_learning/jobs/verify_ml16.py \
  --batch-id ml16_before_20261227 \
  2>&1 | tee results/ml15_ml16/ml16_before_20261227/run.txt
```

Runner đọc đúng 7 bảng contract, pin version, kiểm tra schema Gold, current feature, model artifact f14/RF, source/policy/T/hash, prediction complete/fresh/unique/threshold và gán lại split/label từ Silver. Không ghi bảng production.

Mã thoát: **0** tất cả check trong scope runner đạt; **1** lỗi thực; **2** thiếu evidence bắt buộc. Report có timestamp, commit, cấu hình allowlist, runtime, application ID, versions, actual và reason. Scope runner không tự đóng toàn task: vẫn cần fixture cluster và Superset UI evidence.

Để đối chiếu metrics, tạo `results/ml15_ml16/<audit_batch>/lineage.json` từ bằng chứng gốc, **không điền theo phỏng đoán**:

```json
{
  "model_version": "MODEL_VERSION_THAT_WAS_VERIFIED",
  "training_feature_version": null,
  "training_log": "ABSOLUTE_PATH_TO_ORIGINAL_TRAIN_LOG",
  "reviewed_by": "REVIEWER_WHO_CHECKED_TRAIN_ONLY_AND_VALIDATION_THRESHOLD",
  "retry_before_report": null
}
```

`training_feature_version` phải là số nguyên Delta version đã đối chiếu; `null` mặc định cố ý BLOCKED. Reviewer kiểm tra log/commit chứng minh fit chỉ train, threshold chỉ validation; việc có file log không tự chứng minh điều này. Runner load version đó, score lại bằng artifact sẵn có, kiểm tra counts, PR-AUC/ROC-AUC bằng evaluator ML13, confusion matrix bằng SQL, và constant baseline từ prevalence train. Không chỉnh threshold theo test. Số mẫu cũ 652.712 và threshold 0,15 không được hardcode thành expected.

## 6. Retry inference và audit sau

Chỉ thực hiện khi snapshot/model cố định, không có writer khác, biết **batch ID inference gốc**. Không suy ra batch ID từ ngày hoặc từ training run.

```bash
read -r -p 'Batch ID inference gốc đã xác minh: ' ML14_BATCH_ID
set -o pipefail
PYTHONPATH="$PWD" bash scripts/submit.sh cluster machine_learning/jobs/predict_model.py \
  --batch-id "$ML14_BATCH_ID" \
  2>&1 | tee results/ml15_ml16/cluster_fixture/inference_retry.txt
```

Tạo batch audit mới `ml16_after_20261227`; đặt `lineage.json` giống thông tin train đã xác minh, thêm `retry_before_report` là đường dẫn tuyệt đối tới `audit_*.json` trước retry. Chạy lại `verify_ml16.py` với batch mới.

Expected: cùng model, mọi input version giữ nguyên; prediction có commit mới; `exceptAll` hai chiều trên tất cả cột trừ `scored_at` không có chênh lệch. Chỉ count bằng nhau chưa đủ. Batch metadata khác cũng FAIL, vì đây là retry cùng batch. Không cần chạy lại ML11/train để test retry.

## 7. Đóng task

Lưu expected/actual/status/owner/command/commit/time/versions/app ID/log và screenshot theo từng gate. Thiếu cluster, approval config hoặc lineage → BLOCKED tương ứng, không sửa số liệu cho đẹp.

- ML15 Done: dashboard thật, UI không lỗi, SQL/filter khớp, URL/ảnh/export cấu hình có đủ.
- ML16 Done: local + YARN fixture + audit dữ liệu thật + metrics cùng snapshot + retry đạt, provenance được reviewer xác nhận.
- ML17 nhận evidence đã kiểm chứng; không dùng report local thay cluster.

Tham chiếu API của installer: [Superset 5 datasets schema](https://github.com/apache/superset/blob/5.0.0/superset/datasets/schemas.py), [charts schema](https://github.com/apache/superset/blob/5.0.0/superset/charts/schemas.py), [dashboard schema](https://github.com/apache/superset/blob/5.0.0/superset/dashboards/schemas.py).
