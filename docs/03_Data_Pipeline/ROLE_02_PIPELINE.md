# TV2 — Hướng dẫn Data Pipeline
**Bộ 03 / Data Pipeline Engineer · Owner TV2 · 15–27/12/2026**

## 1. Nhiệm vụ và kết quả cuối
Bạn sở hữu luồng nhận dữ liệu từ hai nguồn REES46, staging, Bronze, chuẩn hóa Silver Events, Data Quality, incremental ingestion, Airflow DAG và Kafka replay. Không viết lại logic phiên/funnel của TV3 hoặc mô hình của TV4. DAG gọi các job của họ theo contract. Mục tiêu là hệ thống tự động nhận, lưu, xử lý và cập nhật dữ liệu, không chuyển file CSV thủ công giữa phân hệ.

| Mốc | Công việc / bàn giao |
|---|---|
| 15–16/12 | ETL01–04: tải, đo 5–7 GB, profile, Data Dictionary, schema 2 nguồn và lịch batch. |
| 17–19/12 | ETL05–09: stage có ID, manifest, Bronze, clean/quarantine, Silver Events; test local/cluster. |
| 20–22/12 | ETL10–12: MERGE/anti-join có khóa, idempotency, Airflow DAG tích hợp TV3/4. |
| 23–24/12 | ETL13–14: Kafka producer/consumer, replay, checkpoint HDFS; chạy toàn bộ nguồn. |
| 25–26/12 | ETL15–16: full vs incremental, retry, data quality, publication test. |
| 27/12 | ETL17: tài liệu, evidence, báo cáo, demo. |

![Luồng ingest và xử lý](../../assets/ingestion.png)

Đầu ra chính: `bronze.events`, `bronze.ingestion_manifest`, `silver.fact_events`, `silver.quarantine_events`, `silver.data_quality_metrics`, `gold.pipeline_health` và `gold.publish_state`. Dùng schema trong contracts/tables.json. Các job nghiệp vụ và ML chạy Spark. Staging có thể dùng Python tuần tự, không phải core Big Data workload.

<!-- PAGE -->
## 2. ETL01–05 — tải, profiling, staging (15–17/12)
1. Tải Multi-category tháng 10 từ REES46 hoặc Kaggle; chọn Cosmetics bổ sung theo ngân sách 5–7 GB thô. Chỉ một người tải toàn bộ. Lưu nguồn/URL/ngày tải/giấy phép. File nén cần kiểm tra sau giải nén (GB hệ thập phân = bytes/1e9); không cần giữ bản CSV đầy đủ nếu gzip đọc được. Nếu tải fail, báo ngay. Cô cần xác nhận cách tính 5 GB.
2. Dùng `scripts/inspect_source.py --input <file.csv.gz>` (hoặc CSV) để đọc từng dòng, ghi checksum của bytes sau giải nén, raw bytes, header, record count, event type, lỗi thiếu cột, min/max thời gian. Không dùng Pandas toàn bộ file. Profiling sâu bằng Spark trên sample rồi full: null theo cột, phân phối giá, distinct user/session/product, top key/skew, timestamps, trùng nội dung (không xóa tự động). Lưu số thật vào `results/data_profile/`.
3. Thống nhất ngày nạp lịch sử, incremental, replay không trùng. Tạo `source_file_id = sha256(bytes CSV)` và event ID từ source + file digest + số record logic. Dùng helper `common/identity.py`. File ID không dựa vào tên file hay Kafka offset. Cùng content khác tên vẫn cùng file ID. CSV logical row parser phải đồng nhất; lỗi cấu trúc báo lỗi, không âm thầm bỏ qua.
4. Script `ingestion/stage_source.py` là mẫu chạy được với CSV/GZ, tạo các chunk JSONL.GZ có định danh ổn định, group theo ngày và chunk rows; thử fixture trước. Dùng `--max-rows-per-chunk 50000`; `--max-output-bytes` giới hạn dung lượng. Chọn source và vùng ngày theo config. Manifest chỉ được ghi sau khi thành công. Chạy trên Master, upload từng chunk đã kiểm chứng vào HDFS rồi mới dọn staging cục bộ theo chính sách. File staging gzip giúp tránh mở một file gzip 5 GB không splittable thành một task. Không giữ archive + CSV giải nén + toàn bộ staging + Bronze nếu vượt ngân sách.

```bash
python scripts/inspect_source.py --input tests/fixtures/multi.csv
python -m ingestion.stage_source --source-id multi_category \
  --input tests/fixtures/multi.csv --output /tmp/cf-stage-demo \
  --max-rows-per-chunk 3 --max-output-bytes 10000000
```

**Nghiệm thu ETL01–05:** có inventory 2 nguồn, dung lượng thật, fixture có 7 multi + 3 cosmetics, ID không đổi khi stage lại vào thư mục khác, manifest ghi đúng count, chunk và checksum. Nếu lỗi CSV không thể parse, ghi lỗi file và không publish. `source_row_number` không phải số dòng vật lý nếu CSV quoted newline.

<!-- PAGE -->
## 3. ETL06–10 — Bronze và Silver (18–20/12)
**Bronze:** raw string + event_id, source_file_id, source_row_number, batch_id, ingestion_mode, ingested_at, source_error/raw_payload khi lỗi. File staging là nguồn tự động, không phải phương thức trao đổi giữa TV2–4. Đọc JSON với explicit schema, không infer; thêm thời gian nhận, chuẩn hóa ingestion mode. Đăng ký bảng Delta trong HMS; đường dẫn nằm dưới `/clickflow/tables/bronze/events`. Một writer Bronze tại một thời điểm.

**Silver:** nhận batch bằng ID, đọc `bronze.events` (không đọc lại CSV). Parse timestamp UTC, `try_cast` hoặc quy tắc parse có kiểm thử, IDs BIGINT, price decimal. Event type lowercase trim; unknown event vào quarantine, thiếu user/product/time cũng quarantine. Brand/category unknown; thiếu session giữ lại và gắn cờ; price lỗi giữ null/quality flag, không dùng cho KPI tiền. Key `source_id:user_id`, `source_id:product_id`. Chỉ xử lý source whitelist. Không đổi event_id; duplicates theo ID mới được loại. `silver.quarantine_events` giữ event_id, batch_id, reason, raw payload, observed_at. Lưu metric count và rule.

**Idempotency:** source rows staging có unique event_id; khi MERGE cần dedup source theo key và phát hiện xung đột payload cùng ID, không chọn bừa. Bronze merge chỉ insert event chưa có; Silver merge upsert cùng event_id. Batch ID không đổi khi retry; manifest key batch_id, update state (PREPARED → BRONZE_READY → SILVER_READY → PUBLISHED hoặc FAILED). Trạng thái từng bước không thay thế kiểm tra counts. Nếu retry sau khi Silver đã commit, đọc lại batch hoặc kiểm chứng no-op; không append lại vô điều kiện.

```sql
MERGE INTO silver.fact_events AS t
USING cleaned_batch AS s ON t.event_id = s.event_id
WHEN NOT MATCHED THEN INSERT *;
```
Đây là mẫu chỉ insert, với raw event bất biến; nếu chủ động sửa quy tắc DQ, tạo migration/version có kiểm thử thay vì đổi ngầm. Các bảng session/Gold dùng MERGE hoặc snapshot do TV3 quyết định theo contract. Batch ID phải gắn cả record khi từ Kafka đi vào Bronze. Không dùng `monotonically_increasing_id` làm ID nguồn.

**Nghiệm thu:** `COUNT(DISTINCT event_id)=COUNT(*)`; số source events = valid + quarantined, đếm theo event ID không đếm số reason. DQ metrics mỗi batch có thể nhiều rule. Chạy lại batch kết quả không đổi; TV3 và TV4 đọc `silver.fact_events` bằng tên bảng, đúng kiểu. Unit test null/invalid, source collision, timestamp tie; fixture có case late batch và duplicate.

<!-- PAGE -->
## 4. ETL11–12 — Airflow và orchestration (21–22/12)
Airflow lập lịch workflow hữu hạn; Spark thực hiện xử lý. Dùng venv riêng cho Airflow, khóa phiên bản 2.10.5 với constraints Python 3.10, DB PostgreSQL riêng khi chuyển LocalExecutor; lab quickstart chỉ dùng thử, không dùng SQLite để chạy song song. Cài trên máy có đủ RAM, chỉ dùng một DAG active run và pool giới hạn workload. Secrets không hardcode. TV1 cung cấp `scripts/submit.sh`, tất cả jobs phải nhận `--batch-id`, `--config`.

![DAG và owner](../../assets/dag.png)

`scripts/submit.sh cluster <script> --batch-id <ID>` là giao diện chuẩn. DAG template (orchestration/dags) chỉ được bật khi đủ jobs và cấu hình manifest. Dùng BashOperator hoặc SparkSubmitOperator nếu provider đã kiểm chứng. XCom chỉ lưu ID, status hoặc path, không chứa triệu record. Lập lịch mỗi 5 phút demo, hàng ngày để kiểm tra archive mới; không có batch thì skip, không tải lại nguồn. `discover` chọn batch PREPARED/FAILED cần retry theo thứ tự; không chạy trùng khi streaming đang ghi Bronze. `run_id` ổn định từ batch; validate & publish sau Gold success. Nếu chưa có model, đánh dấu ML_NOT_READY, business pipeline vẫn chạy; inference có log riêng. Không làm mất batch do task skip sai trigger rule.

**Publish:** TV3 ghi các Gold snapshot có cùng run_id; validate counts/KPI, rồi TV2 cập nhật `gold.publish_state` key `business`. SQL Lab/Superset chỉ đọc `gold.v_*` lọc run publish. Delta ACID theo bảng, pointer chỉ công bố khi mọi output đã commit. `gold.pipeline_health` lưu run/batch/start/end/status/count/version, event_time vs ingestion time. Retry cùng run_id ghi đè/merge snapshot theo key. Không dùng `latest ingestion time` làm watermark cho lịch sử.

**Nghiệm thu:** DAG chạy fixture/100 MB end-to-end, task status, Spark app ID, 10→11 event, refresh SQL. Test fail trước publish, BI vẫn đọc run cũ; retry, publish mới. Nếu integration fail 22/12, dừng tính năng mới. Cả 3 downstream job do owner sửa, không tự sửa logic của họ.

<!-- PAGE -->
## 5. ETL13–14 — Kafka replay (23–24/12)
Kafka là message log, không thay HDFS. Một broker KRaft, topic `clickflow.customer_events`, 3 partition, RF Kafka=1 (không HA), retention đủ consumer đọc hết, byte budget. Chọn Kafka phiên bản và driver Python trong TECH_STACK; môi trường venv riêng. Cấu hình `advertised.listeners` là host/IP mà worker truy cập, không localhost. Kiểm tra producer/consumer console trên lab topic trước.

1. Producer đọc chunk stage thuộc `replay`, không đọc batch đã nạp. Giữ event_id, source_id, source_file_id, batch_id, raw fields. Key là source + user/session để các sự kiện liên quan thường cùng partition, không giả định global ordering. Gửi JSON, tốc độ giới hạn (ví dụ 1000 event/s thử trước), đợi ack, lưu count; retry có thể gửi lại, Bronze chống trùng ID. Không ghi tất cả dữ liệu vào một list.
2. Spark `readStream.format('kafka')`, `from_json(value)` với schema chính thức; lưu malformed payload vào quarantine kỹ thuật, lưu topic/partition/offset nếu cần debug. Kafka connector đúng `spark-sql-kafka-0-10_2.12:3.5.7`. Dùng `maxOffsetsPerTrigger`, `failOnDataLoss=true`, checkpoint bền vững `/clickflow/checkpoints/replay`. Dùng `foreachBatch` + MERGE theo event_id cho từng micro-batch. Dedup source trong batch, retry idempotent; không xóa checkpoint để sửa nhanh.
3. Phương án đơn giản 15 ngày: producer gửi một replay batch, xác nhận ack; Spark Structured Streaming `availableNow` đọc dữ liệu đã có và kết thúc; chỉ sau count/manifest khớp, Airflow chạy downstream. Hoặc stream chạy liên tục nhưng cần ranh giới commit và tránh 2 writer. Không để Airflow chờ vô hạn. Giữ nguyên event_time 2019, ingested_at hiện tại. Chỉ tiến `source_progress.complete_through` khi mọi chunk của khoảng thời gian đã được ghi và Silver sẵn sàng. Batch thiếu dữ liệu không được finalized giả.

**Nghiệm thu:** Kafka offset/count, Spark streaming progress, Bronze count theo batch, Silver/Gold update tự động; restart consumer không trùng. Nếu Kafka chưa ổn, batch Airflow phải chạy độc lập; ghi giới hạn và xử lý P1 sau P0.

<!-- PAGE -->
## 6. ETL15–17 — thực nghiệm, báo cáo, prompt
| Test | Cách kiểm chứng |
|---|---|
| T04–06 | Fixture raw 10; nạp lại không tăng; event invalid vào quarantine, valid + invalid = raw unique IDs. |
| T09/T15 | Nạp late batch E11 (S2 có purchase), cập nhật session/Gold đúng; kill job test trước publish, retry không nhân đôi. |
| EXP02 | Cùng lịch sử + batch mới, full refresh tất cả raw/silver/session vs incremental ingestion & recompute phiên ảnh hưởng; Gold kết quả tương đương; log time, scan bytes, shuffle, spill. |
| DQ | Null, invalid type, source ID, price flag, source mismatch; báo tỷ lệ đo thật. |

Ghi lại Airflow run, log, SQL count, Spark app IDs, thời gian và dung lượng. Không giữ song song nhiều bản full nếu thiếu ổ. Có thể benchmark theo sandbox path, xóa bằng quy trình duyệt an toàn khi hoàn tất. Chương báo cáo giải thích từng công cụ, manifest, ID, retry, lý do không xuất CSV. Cập nhật `results/` chỉ chứa số đo, không chứa dataset hoặc secret.

Sản phẩm code bắt buộc: ingestion/download.py, stage_source.py (starter có sẵn), manifest.py, pipelines/bronze/ingest.py, pipelines/silver_events/clean_events.py, data_quality.py, streaming/producer.py, consumer.py, orchestration/dags/clickflow_master_dag.py. Starter có contract và các điểm nối; bạn phải triển khai các job nghiệp vụ còn TODO.

## 7. Prompt riêng cho AI
Tôi là TV2. Đọc PROJECT_MASTER, DATA_CONTRACT, TECH_STACK, INTEGRATION_GUIDE, AI_INSTRUCTIONS và ROLE_02_PIPELINE. Hướng dẫn tôi theo ETL01–17, mỗi lần làm một task có input/output/test. Bắt đầu file source, profile, fixture local; dùng event_id ổn định, source_id, schema Bronze/Silver chính thức. Hoàn thiện batch và chống trùng trước Kafka. Dùng Airflow gọi job TV3/TV4, không viết thay logic, không export CSV và không chuyển dữ liệu lớn qua XCom. Giải thích lý do từng tool, command, kết quả mong đợi, bước kiểm chứng, commit. Nếu tài liệu xung đột, báo nhóm trưởng trước khi sửa.
