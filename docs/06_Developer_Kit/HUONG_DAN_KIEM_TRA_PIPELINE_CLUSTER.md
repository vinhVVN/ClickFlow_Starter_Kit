# ClickFlow — Hướng dẫn kiểm tra và đồng bộ pipeline trên cluster

Tài liệu dành cho thành viên kiểm tra pipeline bằng terminal và SQL. Mỗi bước trả lời: **xem gì, chạy ở đâu, kết quả có nghĩa gì và làm gì tiếp**. Các SQL dựa trên schema trong `contracts/create_tables.sql` của checkout `feat/ml-pipeline`, commit `422b5ad`; hãy kiểm tra `DESCRIBE` nếu code hoặc bảng thực tế đã đổi.

## 1. Tổng quan luồng và trách nhiệm

```text
TV2: Raw → staging/manifest → Bronze → Silver Events + DQ + coverage
                                                  │
                           TV3: Sessions + Products ├→ Gold nghiệp vụ → publish → BI
                                                  └→ TV4: Features → model → predictions
TV1: HDFS, YARN, Spark/Delta, catalog, Thrift và giám sát cho toàn luồng
```

- **HDFS** lưu file và dữ liệu bảng; **YARN** quản lý tài nguyên cho ứng dụng; **Spark** thực hiện xử lý; **Delta** quản lý dữ liệu và phiên bản của từng bảng.
- **Hive Metastore/catalog** lưu metadata để tìm bảng; **Thrift Server** nhận SQL; **Beeline** gửi SQL; **Airflow** điều phối job. Kafka, nếu triển khai, phát lại dữ liệu lịch sử chứ không phải feed live.
- Batch là một đơn vị nạp; `batch_id` ổn định khi retry. `event_id` nhận diện sự kiện; `source_id` phân biệt nguồn. Business snapshot dùng `run_id`; trong flow v1 thông thường `run_id = batch_id`.
- Không bàn giao CSV giữa các job; CSV nguồn và fixture kiểm thử được phép.

### Mức độ tin cậy của kết quả

`SHOW TABLES` chứng minh catalog thấy tên bảng; `DESCRIBE` cho thấy cột; `SELECT ... LIMIT` chỉ trả về mẫu; `COUNT` cho biết số dòng trong phạm vi truy vấn. Không bước nào một mình chứng minh toàn pipeline đúng. Job YARN `SUCCEEDED` cũng cần đối chiếu log và dữ liệu.

Các query được chạy tuần tự trong lúc job đang ghi **không phải snapshot chung của nhiều bảng**. Đối soát chính thức khi batch đã ổn định, ghi thời điểm, batch/run và phiên bản dữ liệu. Các câu `COUNT`, `GROUP BY`, `COUNT(DISTINCT)`, join và sort có thể quét hoặc shuffle nhiều dữ liệu kể cả khi có `LIMIT` hoặc lọc `batch_id`: chạy theo lịch nhóm, sau khi job nạp hoàn tất và xem `EXPLAIN`/Spark UI.

## 2. Kiểm tra trước khi bắt đầu — TV1 và TV2

### 2.1. Môi trường và phiên bản

Trên máy submit đã được nhóm xác nhận, từ shell Linux (không phải Beeline):

```bash
source ~/clickflow_env.sh
cd ~/ClickFlow_Starter_Kit
hostname
pwd
git branch --show-current
git rev-parse --short HEAD
git status --short
```

**Vì sao:** xác định máy, commit và thay đổi chưa commit. Nếu có file thay đổi, ghi nhận owner; không reset hay pull đè. Đường dẫn repo và file môi trường là ví dụ đã được người dùng xác nhận trên `cf-worker3`; máy submit thực tế cần owner xác nhận.

```bash
java -version
python3 --version
/opt/bigdata/venv/bin/python --version
/opt/bigdata/venv/bin/python -c 'import yaml; print("PyYAML", yaml.__version__)'
hadoop version
spark-submit --version
```

`scripts/submit.sh` gọi `python3 scripts/submit.py`; script yêu cầu Python driver và Python cấu hình executor cùng major.minor. Nếu `python3` là 3.14 còn venv là 3.11, wrapper sẽ từ chối. TV1 xác nhận môi trường và Python trên **từng executor**; không tự cài/hạ phiên bản. Nạp `clickflow_env.sh` trước khi gọi Hadoop/Spark. `configs/versions.env` là pin ứng viên, không tự xem là phiên bản thực tế.

### 2.2. HDFS và YARN

```bash
hdfs dfsadmin -report
yarn node -list -all
yarn application -list -appStates RUNNING,ACCEPTED
df -h
```

- HDFS report: xem số live DataNode, dung lượng còn, `Under replicated blocks`, `Missing blocks`, `Blocks with corrupt replicas`. Lệnh chạy thành công không đồng nghĩa mọi chỉ số đều tốt.
- YARN node: xem NodeManager `RUNNING` và hostname thật. Không tính master là worker vật lý chỉ vì nó chạy NodeManager.
- Application list: xem application đang chạy/chờ. Tên application không đủ chứng minh nó có đang ghi bảng; xem Spark UI, log và hỏi owner. Không khởi động writer thứ hai cùng bảng.
- `df -h`: dung lượng ổ local của máy đang gõ lệnh, không phải dung lượng toàn HDFS.

Khi thiếu bản sao, báo TV1 kiểm tra. Không tự format HDFS, đổi replication hay xóa dữ liệu. Để kiểm tra một application cụ thể, thay ID bằng ID thật:

```bash
yarn application -status <APPLICATION_ID>
```

`RUNNING` chưa phải thành công; `FINISHED` cần xem thêm `Final-State`. Sau khi kết thúc, có thể đọc `yarn logs -applicationId <APPLICATION_ID>`; log có thể dài và chứa thông tin nhạy cảm, kiểm tra trước khi chia sẻ. Khi log aggregation chưa hoàn tất, dùng Spark UI/Airflow task log theo hướng dẫn owner.

### 2.3. Đường dẫn thực tế

```bash
hdfs dfs -ls /lakehouse
hdfs dfs -ls /lakehouse/tables/bronze
hdfs dfs -ls /lakehouse/tables/silver
hdfs dfs -ls /lakehouse/tables/gold
```

Những đường dẫn này được xác nhận trong phiên làm việc trên cluster người dùng và trong `configs/cluster.yaml`; môi trường khác phải đối chiếu config trước. `hdfs dfs -ls` dùng HDFS mặc định của môi trường, không tự chứng minh trùng authority của URI trong config. Một số tài liệu cũ nêu `/clickflow`; không tự tạo hoặc đổi đường dẫn để làm theo snapshot cũ. Thư mục tồn tại không chứng minh bảng catalog hoạt động hay có dữ liệu.

## 3. Vào Beeline một lần, chạy nhiều câu SQL

Từ shell, sau khi nạp môi trường:

```bash
beeline -u 'jdbc:hive2://cf-master:10000/default' -n clickflow
```

Đợi thông báo `Connected to: Spark SQL` và dấu nhắc kết nối. Các câu trong khối `sql` dưới đây được nhập **trong Beeline**, có dấu `;` cuối câu. Nếu thấy `No current connection`, thoát bằng `!quit` và kết nối lại; không gõ dấu nhắc `beeline>` vào lệnh.

```sql
SET spark.sql.session.timeZone=UTC;
SHOW DATABASES;
SHOW TABLES IN bronze;
SHOW TABLES IN silver;
SHOW TABLES IN gold;
```

`SHOW DATABASES` và `SHOW TABLES` kiểm tra tên được đăng ký; chưa chứng minh dữ liệu đúng. Đặt timezone UTC cho phiên SQL để đối chiếu timestamp nhất quán với pipeline. Nếu lệnh `SET` thất bại, dừng và hỏi TV1.

```sql
DESCRIBE bronze.ingestion_manifest;
DESCRIBE silver.fact_events;
DESCRIBE silver.fact_sessions;
DESCRIBE silver.fact_session_products;
DESCRIBE gold.purchase_features;
```

`DESCRIBE` cho biết tên/kiểu cột, không kiểm tra giá trị. So với input thực tế của job trước khi chạy. Thoát Beeline bằng `!quit`; lệnh `hdfs`, `yarn`, `git` được chạy ở shell sau khi thoát.

Ví dụ mẫu, chỉ hiển thị các cột không chứa payload:

```sql
SELECT source_id, event_date, event_type, batch_id
FROM silver.fact_events LIMIT 5;
```

`LIMIT` giới hạn dòng trả về, không bảo đảm giới hạn số file phải đọc; không lấy event cá nhân, `raw_payload` hoặc log nhạy cảm để chia sẻ.

## 4. Raw → Staging → Bronze — TV2

### 4.1. Chuẩn bị nguồn

TV2 xác minh nguồn, dung lượng CSV **sau giải nén**, checksum, header, số record logic và lịch historical/incremental/replay không chồng lấn. Staging tạo chunk và manifest; cùng event giữ `source_id`, `source_file_id`, `source_row_number`, `event_id`, `batch_id` ổn định. Không tự loại event khác ID chỉ vì nội dung giống nhau.

README_PHASE3 mô tả lịch 5 tháng Cosmetics và dành 28–29/02/2020 cho replay. Đó là phạm vi/tài liệu kế hoạch, không phải bằng chứng đã nạp xong; xác nhận với owner và log trước khi dùng. Không thay đường dẫn, cách chia chunk hoặc route của batch đã đăng ký mà chưa có phương án được duyệt.

### 4.2. Kiểm tra manifest — SQL trong Beeline

```sql
SELECT batch_id, source_id, event_date, ingestion_mode, record_count, status,
       created_at, completed_at
FROM bronze.ingestion_manifest
ORDER BY created_at DESC
LIMIT 20;
```

**Để làm gì:** xem các batch gần đây và trạng thái. `ORDER BY` có thể tốn tài nguyên khi manifest lớn. `PREPARED`, `BRONZE_READY`, `SILVER_READY`, `PUBLISHED` hoặc `FAILED` cần đọc cùng log tương ứng. Manifest là trạng thái từng bước, không đảm bảo transaction đa bảng hay coverage thật.

Chọn một `batch_id` thực tế từ kết quả/log. Trong các SQL sau thay **`BATCH_ID_THAT`** bằng đúng ID đó; không gõ dấu `< >`. Ví dụ:

```sql
SELECT batch_id, source_id, record_count, status
FROM bronze.ingestion_manifest
WHERE batch_id = 'BATCH_ID_THAT';
```

Nếu có một dòng, lưu lại `record_count` làm expected; nếu không có, kiểm tra ID và catalog trước. Đếm Bronze khi batch ổn định:

```sql
SELECT COUNT(*) AS bronze_rows,
       COUNT(DISTINCT event_id) AS distinct_event_ids
FROM bronze.events
WHERE batch_id = 'BATCH_ID_THAT';
```

Với batch hoàn chỉnh, đối chiếu số dòng với manifest và unique ID; khác nhau cần TV2 xem log và payload xung đột. `COUNT(DISTINCT)` chỉ xét batch lọc, không chứng minh không trùng với batch khác. Retry cùng ID phải không tăng unique event; so hai lần kiểm tra trên cùng trạng thái đã ổn định.

## 5. Bronze → Silver Events, quarantine, coverage — TV2

### 5.1. Đối soát một batch

Chạy sau khi batch hoàn thành, cùng `BATCH_ID_THAT`:

```sql
SELECT 'bronze' AS layer, COUNT(*) AS rows
FROM bronze.events WHERE batch_id = 'BATCH_ID_THAT'
UNION ALL
SELECT 'silver_valid', COUNT(*)
FROM silver.fact_events WHERE batch_id = 'BATCH_ID_THAT'
UNION ALL
SELECT 'quarantine', COUNT(*)
FROM silver.quarantine_events WHERE batch_id = 'BATCH_ID_THAT';
```

**Ý nghĩa:** đối chiếu số event đầu vào với valid + quarantine. Số bằng nhau là điều kiện cần, chưa chứng minh hai tập ID đúng hoặc không giao nhau; TV2 kiểm tra theo ID và đối chiếu log. Nếu khác, không cập nhật coverage thủ công.

```sql
SELECT reason, COUNT(*) AS rejected_events
FROM silver.quarantine_events
WHERE batch_id = 'BATCH_ID_THAT'
GROUP BY reason
ORDER BY rejected_events DESC;
```

**Để làm gì:** thấy lý do và số dòng quarantine. Không cộng các lý do để đối chiếu nếu cách biểu diễn cho phép một event có nhiều lý do; đối chiếu theo event ID. Không hiển thị `raw_payload` khi chia sẻ.

```sql
SELECT rule_name, input_records, affected_records, measured_at
FROM silver.data_quality_metrics
WHERE batch_id = 'BATCH_ID_THAT'
ORDER BY rule_name;
```

Metrics nhiều rule có thể cùng tính một event; không cộng `affected_records` giữa các rule thành tổng event lỗi. Thiếu session có thể giữ ở `fact_events` và được đánh dấu, không tự gán session để đưa vào funnel.

### 5.2. Kiểm tra coverage

```sql
SELECT source_id, coverage_start, complete_through, updated_at
FROM silver.source_progress
ORDER BY source_id;
```

Khoảng xác nhận là `[coverage_start, complete_through)` UTC: bao gồm đầu, không bao gồm cuối. Chỉ tăng mốc sau khi mọi chunk thuộc khoảng được xác minh. Coverage không dựa trên timestamp event lớn nhất; thiếu ranh giới thì session có thể bị censored. Nếu job đang chạy, xem đây là ảnh chụp; đợi job kết thúc, xem log và đối soát lại.

## 6. Silver Events → Sessions và Products — TV3

TV3 đọc `silver.fact_events` và `silver.source_progress`, tạo `silver.fact_sessions`, `silver.fact_session_products`, `silver.dim_products`. Mã phiên dùng phiên gốc và source namespace; không tự gộp ID từ hai nguồn. Lần xem một dòng không xác nhận bảng đã cập nhật theo batch mới nhất.

```sql
SELECT source_id, session_start, session_end, is_finalized,
       is_censored, updated_batch_id
FROM silver.fact_sessions
LIMIT 5;
```

`is_finalized` là trạng thái đủ biên dữ liệu theo coverage, không phải cam kết sẽ không có late event. Nếu `false`, xem thêm `source_progress` và thời gian bắt đầu/kết thúc; không tự sửa cờ. Theo thiết kế, phiên cần start ≥ coverage_start + 30 phút và end + 30 phút ≤ complete_through; kiểm tra cả censoring và rule thực tế của job.

Kiểm tra khóa cặp trên phạm vi batch/snapshot test khi job đã ổn định:

```sql
SELECT session_key, product_key, COUNT(*) AS n
FROM silver.fact_session_products
GROUP BY session_key, product_key
HAVING COUNT(*) > 1
LIMIT 10;
```

Kết quả rỗng nghĩa là không tìm thấy khóa trùng trong phạm vi **toàn bảng được quét tại thời điểm đó**; query vẫn có thể nặng. Có dòng trả về: lưu key an toàn, báo TV3, không xóa thủ công.

Funnel tính cùng phiên–sản phẩm, thời gian `view < cart < purchase`; timestamp bằng nhau không chứng minh được thứ tự. Một sản phẩm được xem và sản phẩm khác được mua không tạo funnel hoàn chỉnh.

## 7. Gold nghiệp vụ → Publish → BI — TV3 phối hợp TV2

### 7.1. Kiểm tra publish state trước

```sql
SELECT stream_name, run_id, published_at
FROM gold.publish_state;
```

Dòng `business` xác định run đang công bố. Bảng rỗng nghĩa là chưa có pointer nhìn thấy lúc truy vấn; không kết luận tất cả bảng Gold rỗng. Không tự `INSERT` hoặc `UPDATE` pointer: TV2 chỉ publish sau khi sáu snapshot và validation thành công. Delta ACID theo từng bảng, không tự có transaction đa bảng.

### 7.2. Đọc kết quả BI

```sql
SELECT source_id, session_date, viewed_pairs, cart_after_view_pairs,
       purchased_after_cart_pairs, conversion_rate
FROM gold.v_funnel_daily
ORDER BY session_date DESC
LIMIT 20;
```

View lọc qua pointer business. Nếu rỗng, kiểm tra publish state, snapshot và filter thay vì tự publish. `ORDER BY` vẫn có thể xử lý nhiều dữ liệu. Superset dùng view qua SQL, không import CSV.

### 7.3. Kiểm tra invariant funnel cho một run

Thay `RUN_ID_THAT` bằng run đã xác minh; query có thể quét snapshot:

```sql
SELECT source_id, session_date, viewed_pairs, cart_after_view_pairs,
       purchased_after_cart_pairs
FROM gold.funnel_daily
WHERE run_id = 'RUN_ID_THAT'
  AND (viewed_pairs < cart_after_view_pairs
       OR cart_after_view_pairs < purchased_after_cart_pairs
       OR viewed_pairs < 0 OR cart_after_view_pairs < 0
       OR purchased_after_cart_pairs < 0)
LIMIT 20;
```

Mong đợi không có dòng vi phạm `N3 ≤ N2 ≤ N1`; bảng rỗng/run sai cũng cho kết quả rỗng, nên trước đó xác nhận run có dữ liệu. Tỷ lệ phải tính từ tổng count cùng grain; mẫu số 0 trả NULL. Bỏ giỏ là proxy trên các cặp finalized có cart, không phải doanh thu hay nguyên nhân thực tế.

Fixture chuẩn: 10 event → 4 session, 5 cặp, funnel 4/3/1, bỏ giỏ 2/3; thêm E11 → 11 event, 4 session, 5 cặp, funnel 4/3/2, bỏ giỏ 1/3. Đây là **expected của fixture**, không phải kết quả dataset thật.

## 8. Silver → Features → Model → Predictions — TV4

### 8.1. Kiểm tra bảng và schema

```sql
DESCRIBE gold.purchase_features;
SELECT feature_id, source_id, policy_version, is_current
FROM gold.purchase_features LIMIT 1;
```

Một dòng chỉ cho biết có ít nhất một feature; rỗng không cho phép tự thay schema. Trong checkout đang đối chiếu, EPP writer yêu cầu `observation_interaction_count` và bộ 14 feature, trong khi bảng v1 có schema khác. Xác minh lại cluster và code cùng commit trước khi chạy; TV4/leader chốt cách đồng bộ và migration an toàn. Không drop, overwrite hoặc tự tạo lại bảng.

`configs/cluster.yaml` đang ghi policy v1/3 events/multi_category; module EPP hiện cấu hình Cosmetics, T=2..8, job ghi mặc định T=5. Không giả định chỉnh YAML sẽ đổi các hằng số trong code. Xác nhận policy đang sử dụng trước khi train/predict.

### 8.2. Kiểm tra registry, metric và prediction

```sql
SELECT model_version, source_id, model_type, policy_version,
       threshold, trained_at, status
FROM gold.model_registry
ORDER BY trained_at DESC LIMIT 20;
```

Model ACTIVE cần khớp nguồn, policy và schema feature. Một dòng ACTIVE không chứng minh artifact load được hay model đã đạt kiểm thử.

```sql
SELECT model_version, split, eligible_count, positive_count,
       precision, recall, f1, roc_auc, pr_auc, evaluated_at
FROM gold.ml_evaluation
ORDER BY evaluated_at DESC LIMIT 20;
```

Nếu rỗng, kiểm tra job có thực sự ghi bảng hay chỉ in log. Không tự điền metric. So sánh model trên cùng split/dữ liệu và không dùng test để chọn tham số.

```sql
SELECT feature_id, source_id, model_version, probability,
       prediction, scored_at, batch_id
FROM gold.purchase_predictions LIMIT 5;
```

Một dòng prediction không chứng minh hợp lệ. Nghiệm thu cần test no-leakage, split không trùng session, model version đúng và retry không trùng `(feature_id, model_version)`; không chia lại session của TV3 trong job ML.

## 9. Airflow, retry và publication — TV2

Chạy từng job bằng tay trong sandbox và kiểm tra đầu ra trước khi nối DAG. Airflow chỉ truyền metadata nhỏ, Spark xử lý dữ liệu; training chạy riêng. Khi không có batch phải no-op/skip có log. Không chạy hai writer cùng bảng; không reset checkpoint để sửa lỗi.

DAG Cosmetics trong checkout gồm historical và incremental đến Silver; template DAG tổng chưa phải bằng chứng flow end-to-end. Trước khi bật lịch, TV2 kiểm tra đúng entrypoint, batch/run ID, `max_active_runs`, pool/lock và trạng thái job cũ. Nếu business Gold thành công nhưng ML chưa sẵn sàng, log rõ `ML_NOT_READY`/lỗi ML theo thiết kế; không khẳng định đã có dự đoán.

Nếu failure sau một commit, đọc log và trạng thái từng bảng; retry dùng batch ID ổn định theo quy trình owner, không xóa Delta log, reset manifest hay checkpoint. Các bước `FAILED → retry` phải được thử trên fixture/sandbox trước.

## 10. Kiểm thử, tối ưu và báo cáo

### 10.1. Thứ tự nghiệm thu

1. Local fixture: identity, DQ, session/funnel, late event và leakage.
2. Fixture/sandbox riêng trên cluster: Spark YARN, Delta, shared catalog, 1 batch từ Raw → Silver → sessions → Gold → ML, theo các job đã hoàn thành.
3. Retry cùng batch: không tăng event/feature/prediction trùng; so kết quả theo key.
4. Cố tình fail trước publish trong sandbox: BI vẫn đọc run cũ; retry xong mới chuyển pointer.
5. Khi có bằng chứng nhỏ, chạy dữ liệu thật theo lịch nhóm; benchmark tách biệt workload nạp.

Chưa coi snapshot/fixture local là kết quả full dataset hay cluster. Không đổi bảng thật để làm test pass.

### 10.2. Tối ưu dựa trên phép đo

Lưu commit, application ID, nguồn/batch, input count/bytes, số worker/host, thời gian, shuffle/spill, disk và cache. So cùng dữ liệu/workload giữa các lần, chạy lặp và báo median khi khả thi. Dùng Spark UI để xác định điểm nghẽn trước khi đổi partition, executor, cache hay gom chunk.

Incremental cần tính lại session bị ảnh hưởng và phiên đổi trạng thái do coverage; so với full rebuild theo key và metric trước khi công bố. Không cộng distinct sessions giữa batch. Nếu thiếu tài nguyên, điều phối lịch và kiểm tra storage; không xóa thủ công file Delta hoặc checkpoint.

### 10.3. Mẫu ghi kết quả

```text
Thời điểm UTC:
Máy / môi trường / owner:
Nhánh / commit:
Source / batch_id / run_id / application_id:
Bước đang kiểm tra:
Lệnh hoặc SQL:
Expected:
Actual + log / vị trí bằng chứng:
PASS / FAIL / CHƯA KIỂM CHỨNG:
Blocker:
Task và owner tiếp theo:
```

## 11. Các giới hạn đã biết của checkout 422b5ad

Đây là kiểm tra mã nguồn, không khẳng định trạng thái cluster sau này:

- `pipelines/sessions/build_sessions.py` chặn cluster và yêu cầu local/UTC; TV3 cần hoàn thiện và thử YARN trước khi dùng.
- `pipelines/gold/build_gold_analytics.py` còn chặn entrypoint snapshot đầy đủ; có luồng local cho ba bảng funnel/cart.
- `orchestration/discover_batch.py` và `orchestration/validate_publish.py` còn `NotImplementedError`; không bật DAG tổng với giả định chúng đã hoàn thành.
- Job ML EPP và bảng feature v1 cần thống nhất schema; job train hiện in metric nhưng chưa chứng minh đã ghi `gold.ml_evaluation`.
- `scripts/health_check.sh` hiện kiểm tra `/clickflow`, khác root `/lakehouse` trong cấu hình cluster đang được đối chiếu; chạy các lệnh kiểm tra riêng phù hợp thay vì coi lỗi đường dẫn đó là lỗi HDFS.

Nếu bạn có kết quả mới, ghi thời gian, commit, lệnh và evidence; không sửa bảng hoặc file cấu hình chỉ dựa vào nhận xét trong tài liệu này.
