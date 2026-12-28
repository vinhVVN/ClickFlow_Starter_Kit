# Bàn giao phiên từ TV3 cho TV4

## Đợt 100 batch Cosmetics · 23/12/2026

Đã ghi `silver.fact_sessions` bằng Spark SQL qua Thrift lúc 13h06 giờ Việt Nam. Phạm vi từ 01/10 đến hết 01/11/2019 UTC. Dùng đúng bộ phiên bản sau vì TV2 đã nạp thêm sự kiện sau khi TV3 ghi phiên.

| Bảng Delta | Phiên bản | Kết quả |
|---|---:|---|
| silver.fact_events | 10 | 4.221.397 event_id duy nhất, 681 dòng thiếu mã phiên |
| silver.fact_sessions | 2 | 898.901 khóa duy nhất, 4.220.716 sự kiện được gán phiên |
| silver.source_progress | 2 | Từ 01/10/2019 00h00 đến trước 02/11/2019 00h00 UTC |

898.647 phiên đã chốt, 254 phiên sát biên. Có 30.247 phiên phát sinh mua và 253.385 sự kiện mua thuộc phiên. Giao dịch thêm 873.539 phiên, sửa 524 phiên, giữ nguyên 24.838 phiên và không xóa dòng nào.

**Không ghép bản mới nhất của fact_events với bộ phiên này.** Phiên bản 11 có thêm 478.365 sự kiện ngày 02–05/11 chưa thuộc đợt bàn giao. Dùng Delta time travel để đọc nhất quán. Nếu phiên bản hết hạn lưu giữ hoặc số liệu không khớp, dừng và xác nhận lại với TV3. Phạm vi này chưa đủ cho validation tháng 01/2020 và test tháng 02/2020.

Trong Spark đã kết nối catalog chung, dùng đoạn sau với code TV4 nhánh ML tại bb98e0f. Đặt [file đọc snapshot](../../scripts/read_tv3_snapshot_20261223.py) trong scripts hoặc trên PYTHONPATH. Đoạn này chỉ đọc dữ liệu, không ghi feature hoặc đổi schema.

```python
from scripts.read_tv3_snapshot_20261223 import read_tv3_snapshot
from machine_learning.session_adapter import build_event_sessions
from machine_learning.pipeline import build_epp_dataset

spark.conf.set("spark.sql.session.timeZone", "UTC")
events, sessions, progress = read_tv3_snapshot(spark)
mapping = build_event_sessions(events, sessions)
if mapping.count() != 4_220_716:
    raise RuntimeError("Kiểm tra lại mapping TV3 trước khi dựng EPP")
result = build_epp_dataset(events, sessions, progress, mapping)
```

Nếu chỉ muốn đọc từ SQL Lab, chạy riêng từng câu sau. Xác nhận phiên bản trước khi chạy pipeline vì hàm run_epp_features hiện đọc bảng mặc định.

```sql
SELECT COUNT(*) FROM silver.fact_events VERSION AS OF 10;
SELECT COUNT(*), COUNT(DISTINCT session_key), SUM(event_count)
FROM silver.fact_sessions VERSION AS OF 2;
SELECT * FROM silver.source_progress VERSION AS OF 2;
```

## Cách xác định phiên

Mỗi dòng là một phiên gốc của một người dùng tại một nguồn. Dùng UTC. Loại khoảng trắng ở hai đầu `user_session` theo quy tắc `str.strip()`, giữ nguyên chữ hoa, chữ thường và khoảng trắng bên trong. Nếu mã phiên null hoặc rỗng sau chuẩn hóa, vẫn giữ sự kiện trong `fact_events` và bỏ qua khi dựng phiên. Không tự nối phiên theo khoảng nghỉ hay cắt phiên lúc nửa đêm.

Khóa là SHA-256 của mảng JSON UTF-8 không có khoảng trắng giữa các phần tử. Ba phần tử đều là chuỗi, theo thứ tự nguồn, ID người dùng dạng thập phân và mã phiên đã chuẩn hóa. Ví dụ user 101 và 202 cùng mã `shared` tạo hai khóa khác nhau. Dùng `common.identity.session_key` hoặc biểu thức Spark tương đương dưới đây.

```python
from pyspark.sql import functions as F
sid = F.regexp_replace("user_session", r"(?U)^[\s\x1c-\x1f]+|[\s\x1c-\x1f]+$", "")
key = F.sha2(F.to_json(F.array("source_id", F.col("user_id").cast("string"), sid)), 256)
mapping = events.where(sid.isNotNull() & (sid != "")).select(
    "event_id", "source_id", key.alias("session_key"))
```

Trong nhánh ML, dùng `machine_learning.session_adapter.build_event_sessions(events, sessions)`. Adapter tính khóa và chặn trường hợp phiên không tồn tại hoặc sai nguồn. `fact_events` không có sẵn `session_key`. Không nối chỉ theo `user_id` hay chỉ theo `user_session`.

## 17 cột của silver.fact_sessions

| Cột | Kiểu SQL | Ý nghĩa |
|---|---|---|
| session_key | STRING | Khóa duy nhất của phiên gốc |
| source_id | STRING | Nguồn, ví dụ cosmetics |
| user_key | STRING | source_id ghép dấu hai chấm và user_id |
| session_start | TIMESTAMP | Thời gian sự kiện đầu tiên |
| session_end | TIMESTAMP | Thời gian sự kiện cuối cùng |
| session_date | DATE | Ngày bắt đầu theo UTC |
| duration_seconds | BIGINT | Chênh lệch hai mốc sau khi đổi ra giây Unix |
| event_count | BIGINT | Số sự kiện thuộc phiên |
| view_count | BIGINT | Số lượt view |
| cart_count | BIGINT | Số lượt cart |
| remove_count | BIGINT | Số lượt remove_from_cart |
| purchase_count | BIGINT | Số sự kiện purchase, không suy ra số đơn hàng |
| unique_products | BIGINT | Số product_key khác nhau trong phiên |
| has_purchase | BOOLEAN | purchase_count lớn hơn 0 |
| is_finalized | BOOLEAN | Đủ khoảng bao phủ hai đầu theo quy tắc bên dưới |
| is_censored | BOOLEAN | Phủ định của is_finalized |
| updated_batch_id | STRING | Batch kích hoạt lần thay đổi dòng gần nhất |

Phiên đủ bao phủ khi `session_start >= coverage_start + 30 phút` và `session_end + 30 phút <= complete_through` của cùng nguồn. Dấu bằng được tính. Mốc 30 phút dùng để kiểm tra hai biên dữ liệu. Event đến muộn vẫn có thể thay đổi phiên. Khi có thay đổi, đọc lịch sử đầy đủ và tính lại.

**Tránh rò rỉ nhãn**. TV3 cung cấp thống kê toàn phiên. TV4 phải tính feature từ các sự kiện quan sát được tới cutoff. Không đưa trực tiếp has_purchase, purchase_count, thời lượng toàn phiên hoặc các tổng toàn phiên vào vector dự đoán. Việc chia train, validation, test và gán nhãn theo thời điểm thuộc pipeline ML của TV4.

## Kiểm tra trên catalog chung

Khi ba bảng hiện hành cùng đợt, chạy [SQL đối soát](../../scripts/audit_session_handoff.sql) với Spark SQL UTC. Mỗi nguồn cần số khóa bằng số phiên, số phiên sai bằng 0 và tổng event đã gán bằng số event có mã phiên. Xem thêm phiên bản Delta trong log vì các bảng cập nhật riêng. Nếu số liệu khác, tạm dừng ML và xác minh lại snapshot.

## Chạy lại bằng PySpark cho đợt khác

Từ gốc repo, chạy bài kiểm tra local với Spark 3.5.7 và Delta đã có trong Spark jars. Thêm `--tv4` khi các module ML của Bảo đã nằm trên PYTHONPATH. Khi Spark chưa có Delta, thêm tùy chọn `--packages io.delta:delta-spark_2.12:3.3.2` trước file Python cho bản local.

```bash
spark-submit --master 'local[2]' --deploy-mode client --driver-memory 2g \
  --conf spark.eventLog.enabled=false --conf spark.hadoop.fs.defaultFS=file:/// \
  scripts/verify_session_handoff.py
```

Trên cụm, dùng [job bàn giao](../../pipelines/sessions/handoff_sessions.py) khi chỉ cần cập nhật phiên. Cần một writer và nguồn ổn định. Đặt TV3_EXPECT_EVENTS, TV3_EXPECT_BATCHES theo bàn giao đã xác nhận của TV2. Job này chỉ dùng cho đợt không có quarantine. Biến HADOOP_CONF_DIR và CLICKFLOW_DRIVER_HOST theo hướng dẫn cluster của TV1.

```bash
python3 scripts/submit.py cluster pipelines/sessions/handoff_sessions.py --batch-id latest_ready
```

`latest_ready` chọn batch theo event_date lớn nhất, dùng batch_id lớn nhất để phá hòa. Đây là ID kích hoạt cho lần dựng lại, không phải thứ tự sự kiện. Job quét toàn bộ Silver, đối soát manifest và khóa, kiểm tra phiên bản trước khi MERGE, giữ nguyên dòng không đổi và đọc lại Delta sau ghi. Nếu có lỗi sau MERGE, kiểm tra phiên bản và dữ liệu thực tế trước khi chạy lại. Job này không đổi các bảng sản phẩm, Gold hoặc con trỏ publish. ANA12 đầy đủ còn cần kiểm tra incremental và Gold với TV2.
