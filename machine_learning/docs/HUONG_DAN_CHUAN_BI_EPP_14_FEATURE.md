# Chuẩn bị training EPP Cosmetics với 14 feature

Tài liệu dành cho TV4 chuẩn bị ML trước khi dữ liệu từ TV2/TV3 được bàn giao đầy đủ. Đây là hướng dẫn dựa trên code trong repo, không phải bằng chứng job đã chạy trên cluster.

## 1. Bài toán và phạm vi

- **Bài toán:** dự đoán liệu phiên Cosmetics có purchase sau thời điểm quan sát sớm hay không.
- **Policy hiện tại:** `epp_v4_cosmetics_t05`, với `T=5` tương tác `view`, `cart`, `remove_from_cart` đầu tiên; không đếm `purchase` vào T.
- **Cutoff:** thời gian của tương tác thứ 5. Loại phiên có purchase trước hoặc tại cutoff, hoặc thứ tự tương tác tại ranh giới cutoff bị mơ hồ do trùng timestamp.
- **Feature:** tính từ prefix tới cutoff; popularity dùng lịch sử view trước ngày bắt đầu phiên. Không đưa label hoặc tổng kết cuối phiên vào vector.
- **Giới hạn:** pipeline hiện tạo observation từ phiên có split hợp lệ và finalized; chưa chứng minh chấm điểm phiên đang mở. Đây là đánh giá offline từ dữ liệu lịch sử.

Nguồn chuẩn cho thứ tự vector là [`machine_learning/config.py`](../config.py); logic tính nằm trong [`features.py`](../features.py), [`prefix.py`](../prefix.py) và [`popularity.py`](../popularity.py).

## 2. Mười bốn feature theo đúng thứ tự vector

Một dòng feature ứng với một `session_key`, cutoff và policy. Thứ tự dưới đây quan trọng: model dùng `VectorAssembler` theo danh sách này.

| # | Cột | Ý nghĩa và cách tính |
|---|---|---|
| 1 | `view_count` | Số event `view` trong prefix. |
| 2 | `unique_viewed_product_count` | Số `product_id` khác nhau được view trong prefix; ID thiếu không được đếm. |
| 3 | `observed_duration_minutes` | Số phút từ `session_start` đến cutoff, giữ phần lẻ. |
| 4 | `view_rate_per_minute` | `view_count / observed_duration_minutes`; bằng `0.0` nếu thời lượng không dương. |
| 5 | `max_product_popularity` | Popularity lớn nhất của sản phẩm được view trong prefix. |
| 6 | `min_product_popularity` | Popularity nhỏ nhất của sản phẩm được view trong prefix. |
| 7 | `mean_observed_view_dwell_minutes` | Trung bình khoảng cách phút từ một view đến timestamp khác tiếp theo **đã nằm trong prefix**; view không có timestamp tiếp theo không đóng góp vào trung bình. |
| 8 | `unique_viewed_category_count` | Số `category_id` khác nhau quan sát ở các view trong prefix; ID thiếu không được đếm. |
| 9 | `session_start_hour_utc` | Giờ bắt đầu phiên theo UTC, 0–23. |
| 10 | `session_start_day_of_week` | Thứ của ngày bắt đầu phiên theo UTC: thứ Hai là 0, Chủ nhật là 6. |
| 11 | `is_weekend` | `1.0` nếu phiên bắt đầu vào thứ Bảy hoặc Chủ nhật UTC, ngược lại `0.0`. |
| 12 | `session_start_day_of_year` | Thứ tự ngày trong năm UTC, bắt đầu từ 1. |
| 13 | `cart_event_count` | Số event `cart` trong prefix. |
| 14 | `remove_from_cart_event_count` | Số event `remove_from_cart` trong prefix. |

Tất cả cột vector được ghi dưới dạng `DOUBLE`. Popularity của sản phẩm ở ngày bắt đầu phiên là số view lịch sử của sản phẩm chia tổng số view lịch sử cùng nguồn, chỉ tính các ngày **trước** ngày bắt đầu phiên, trong phạm vi lịch sử do code cấu hình. Tổng view gồm cả view thiếu product. Nếu không có lịch sử, popularity bằng 0; nếu không có view/product hợp lệ, một số feature có thể là `NULL`. Code model hiện thay các giá trị feature `NULL` bằng `0.0` trước `VectorAssembler`; không hiểu mặc định này là imputation theo trung bình train.

Ví dụ giả: 5 tương tác `view, view, cart, view, remove_from_cart` cho `view_count=3`, `cart_event_count=1`, `remove_from_cart_event_count=1`. Đây chỉ là ví dụ, không phải số đo từ cluster.

## 3. Đầu vào và label

| Đầu vào | Mục đích |
|---|---|
| `silver.fact_events` | Event gốc đã chuẩn hóa để xác định prefix và purchase. |
| `silver.fact_sessions` | Session do TV3 bàn giao; xác định ranh giới, trạng thái và split. |
| `silver.source_progress` | Coverage nguồn để xác nhận phiên có đủ dữ liệu quan sát. |

Các bảng phải cùng snapshot nhất quán; mapping event–session phải khớp khóa TV3, giữ `event_id` và `source_id`. Job không tự tạo session cho event thiếu session. Session có purchase sau cutoff nhận label 1; phiên đủ điều kiện và không purchase sau cutoff nhận label 0. Phiên không đủ cơ sở gán nhãn phải bị loại khỏi train/eval hoặc giữ label NULL theo logic hiện tại, không tự coi là negative.

Split trong [`config.py`](../config.py), theo UTC và ở cấp session:

| Split | Khoảng thời gian |
|---|---|
| train | `[2019-10-01, 2020-01-01)` |
| validation | `[2020-01-01, 2020-02-01)` |
| test | `[2020-02-01, 2020-03-01)` |

Session và thời gian closure phải nằm trong cùng khoảng, đủ coverage, finalized và không censored. Train dùng train; validation chọn threshold; test để đánh giá cuối. Không đổi split hoặc policy tùy ý để có kết quả.

## 4. Việc chuẩn bị trước khi chạy

1. **Local:** chạy fixture/test phù hợp. Ví dụ kiểm tra việc chặn training thiếu lớp:

   ```bash
   JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 \
   SPARK_LOCAL_IP=127.0.0.1 \
   PYSPARK_PYTHON=/home/nvbao/miniconda3/envs/cvision/bin/python \
   /home/nvbao/miniconda3/envs/cvision/bin/python -B \
     -m unittest discover -s tests/integration -p test_epp_train_readiness.py -v
   ```

   Các đường dẫn trên là môi trường local đã dùng trong workspace; máy khác cần dùng môi trường Spark đã được nhóm chốt. Kỳ vọng `OK`; fixture không thay thế test cluster.

2. **TV2/TV3:** xác nhận events, sessions, progress có đủ phạm vi, mapping và snapshot nhất quán. Dữ liệu cluster từng kiểm tra có session ngày 01/11/2019; cần đo lại khi bàn giao, không mặc định vẫn như vậy.
3. **TV1/TV4:** chuẩn bị namespace và location sandbox; tạo bảng theo đúng [`contracts/create_tables.sql`](../../contracts/create_tables.sql) và kiểm thử. Bảng `gold.purchase_features` trên cluster từng được kiểm tra là schema cũ. `CREATE TABLE IF NOT EXISTS` không nâng cấp bảng hoặc view cũ.
4. **Cutover:** thực hiện backup độc lập đã kiểm chứng, thử Delta MERGE/view/retry và thống nhất với leader, TV1/TV2/TV3/TV4 theo [kế hoạch migration](EPP_FEATURE_MIGRATION.md). Không tự drop bảng, xóa Delta log hoặc reset checkpoint.
5. **Full snapshot:** job feature hiện yêu cầu snapshot Silver đầy đủ, ổn định và không có writer đồng thời; không chạy job này cho batch con. Xác nhận bằng flag/biến môi trường không tự kiểm tra điều kiện.

## 5. Flow khi đủ điều kiện trên cluster

Theo lựa chọn của người chạy, submit từ **`cf-worker3`**. Đây là điểm khác với hướng dẫn tích hợp mặc định submit từ master; TV1 cần xác nhận worker 3 có đủ môi trường và mạng trước khi dùng làm máy submit. Với `spark.master=yarn` và `deploy_mode=client`, driver chạy trên worker 3, còn YARN cấp executor trên các node có tài nguyên. Submit một lần, không chạy lệnh train riêng trên từng worker. Không mặc định YARN sẽ cấp executor trên cả ba worker.

### 5.1. Kiểm tra máy submit và code

Trên terminal worker 3:

```bash
hostname
cd ~/ClickFlow_Starter_Kit
git status --short --branch
git log -1 --oneline
```

Kỳ vọng `hostname` là `cf-worker3`; commit phải chứa đầy đủ thay đổi ML đã được nhóm đồng bộ. `git fetch` chỉ tải thông tin từ remote, không cập nhật code đang checkout. Nếu code trong workspace phát triển chưa commit/push, worker không thể nhận thay đổi đó qua pull. Kiểm tra các thay đổi local trước khi cập nhật; không ghi đè hoặc xóa chúng.

Kiểm tra môi trường đã được TV1 cấu hình trên worker:

```bash
command -v spark-submit
printf 'HADOOP_CONF_DIR=%s\nYARN_CONF_DIR=%s\nCLICKFLOW_DRIVER_HOST=%s\n' \
  "$HADOOP_CONF_DIR" "$YARN_CONF_DIR" "$CLICKFLOW_DRIVER_HOST"
python3 -c 'import sys; print("driver:", sys.version.split()[0])'
/opt/bigdata/venv/bin/python -c 'import sys; print("executor:", sys.version.split()[0])'
```

Wrapper yêu cầu ít nhất một trong `HADOOP_CONF_DIR`, `YARN_CONF_DIR`; `CLICKFLOW_DRIVER_HOST` phải được các executor kết nối tới. Phiên bản Python major.minor của driver `python3` và executor phải khớp. Nếu thiếu biến hoặc không khớp, dùng cấu hình môi trường do TV1 xác nhận cho worker; không giả định `~/clickflow_env.sh` của master tồn tại trên worker. Đồng thời xác nhận quyền đọc HDFS/catalog, ghi Gold/model và đủ tài nguyên cho driver.

Lệnh `bash scripts/submit.sh cluster ...` tự lấy `master: yarn` và `deploy_mode: client` từ `configs/cluster.yaml`; không thêm `--master` trực tiếp vào wrapper. Kiểm tra Spark UI mục **Executors** để xác nhận hostname và số executor thực tế.

### 5.2. Tạo feature

Chỉ tiếp tục sau khi TV1 xác nhận môi trường Spark/YARN, catalog và sandbox; không chạy vào bảng dùng chung khi chưa hoàn tất migration.

Sau khi kiểm tra các điều kiện full snapshot ở mục 4:

```bash
export CLICKFLOW_EPP_STABLE_FULL_SNAPSHOT=1
bash scripts/submit.sh cluster machine_learning/jobs/build_purchase_features.py --batch-id epp_features_001
unset CLICKFLOW_EPP_STABLE_FULL_SNAPSHOT
```

Lệnh ghi `gold.purchase_features`, gồm cả vô hiệu hóa feature cũ không còn trong snapshot cùng source/policy. Kiểm tra exit code, `EPP_ML11_FEATURE_BUILD` và application ID; không xem chỉ có log bắt đầu là thành công. Biến xác nhận chỉ dùng cho lệnh feature sau khi operator xác minh các điều kiện, không phải bằng chứng snapshot đã ổn định.

### 5.3. Kiểm tra split

Kiểm tra split và label trong Beeline:

```sql
SELECT split, label, COUNT(*) AS rows
FROM gold.purchase_features
WHERE source_id = 'cosmetics'
  AND policy_version = 'epp_v4_cosmetics_t05'
  AND observation_interaction_count = 5
  AND is_current = true
GROUP BY split, label
ORDER BY split, label;
```

Mỗi split cần có cả label 0 và 1. Khi worker đã đồng bộ commit chứa thay đổi kiểm tra readiness, job train kiểm tra điều kiện này trước khi fit, nhưng không tự chứng minh cỡ mẫu đại diện hoặc không leakage. Kiểm tra thêm uniqueness, coverage, split không chồng và test T11–T13 trước nghiệm thu.

### 5.4. Train và inference

Trong **catalog/registry sandbox đã xác nhận**:

```bash
bash scripts/submit.sh cluster machine_learning/jobs/train_model.py --batch-id epp_train_001
```

Job hiện mặc định lưu và kích hoạt model sau train; điều đó có thể ảnh hưởng inference đang dùng registry. Ghi `EPP_TRAIN_SPLIT_COUNTS`, `EPP_ML13_RESULT`, application ID, model version, metric và thời gian thực tế. Model artifact không overwrite: nếu lỗi sau khi lưu artifact, kiểm tra log và registry trước khi xử lý retry. Metric hiện in log; chưa chứng minh ghi `gold.ml_evaluation`.

Sau khi có đúng model ACTIVE phù hợp trong môi trường thử:

```bash
bash scripts/submit.sh cluster machine_learning/jobs/predict_model.py --batch-id epp_predict_001
```

Kiểm tra prediction duy nhất theo `(feature_id, model_version)`, model/policy/schema hash, probability hợp lệ và retry không tạo trùng. Việc submit cluster, Delta MERGE, view và prediction thật cần có log riêng; không suy ra thành công từ test local.

## 6. Lưu ý khi báo cáo

- Không công bố chỉ số model hoặc tốc độ nếu chưa có log thực tế.
- So sánh baseline/LR/RF là mục tiêu trong role; job EPP hiện tại dùng Random Forest, chưa coi việc so sánh đã hoàn tất.
- Policy EPP Cosmetics T=5 hiện tại khác một số tài liệu master cũ mô tả T=3/Multi-category. Khi trình bày cần ghi policy áp dụng và cập nhật các tài liệu lệch theo quyết định leader.
- Stack cluster thực tế và pin ứng viên có chênh lệch Delta được ghi nhận; TV1 xác nhận version trước khi nghiệm thu, không tự nâng cấp.
