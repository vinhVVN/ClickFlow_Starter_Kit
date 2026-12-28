# ANA04 · Tái dựng phiên từ Silver

**Đặng Minh Tài · TV3 · 18/12/2026**
[Thiết kế ANA03](ANA03/README.md) · [Mã xử lý](../../pipelines/sessions/reconstruct_sessions.py) · [Kiểm thử](../../scripts/verify_ana04.py) · [Kết quả](../../results/ana04/verification.txt)

## 1. Chạy bằng fixture của nhóm

Giải nén và mở terminal ở thư mục chứa contracts, configs và scripts. Dùng môi trường dự án có Python, PyYAML, Java và Spark như configs/versions.env. Spark cần truy cập Maven cho lần đầu hoặc dùng JAR Delta tương ứng có sẵn. Không cần tải dataset, khởi tạo HDFS hoặc chạy notebook. Chạy từng lệnh trong tiến trình mới.

```bash
python -m unittest discover -s tests -v
spark-submit --master "local[2]" --packages io.delta:delta-spark_2.12:3.3.2 scripts/verify_ana04.py
spark-submit --master "local[2]" scripts/verify_ana04_scale.py
```

Có thể thay tham số --packages bằng --jars với hai đường dẫn JAR Delta Spark 2.12 và Delta Storage 3.3.2, phân cách bằng dấu phẩy. Trên Windows dùng spark-submit.cmd. Bộ kiểm tra tạo catalog in-memory và thư mục Delta tạm riêng rồi dọn thư mục thử khi thoát. Không chạy trình kiểm tra trong phiên Hive production. Exit code khác 0 là chưa đạt.

## 2. Đọc kết quả

- Mẫu JSON ở results/etl04 dùng 10 dòng do TV2 chuẩn bị. Spark ép kiểu theo hợp đồng, giữ BIGINT và DECIMAL. Không tính lại ID từ CSV đã chuyển xuống dòng LF. Nếu bytes file đổi, checksum và ID cũng đổi.
- 7 sự kiện Multi-category tạo 3 phiên và 4 bước chuyển tiếp. 3 sự kiện Cosmetics tạo thêm 1 phiên. Cùng số người dùng 1 và mã s1 nhưng khác nguồn nên không trùng khóa.
- Với E11, người dùng 2 của Multi-category mua lúc 08:06. Dù batch chỉ có 1 dòng, phải lấy cả View 08:00 và Cart 08:03. Phiên s2 dài 360 giây, tổng số phiên vẫn là 4.
- 4/3/1 và 4/3/2 là kết quả oracle tests/reference_logic.py chạy trên các dòng Spark đã gắn khóa, không phải kết quả job Gold.
- Kiểm tra quy mô sinh 250.000 sự kiện bằng Spark, 50.000 phiên và 2 lô. Kích thước đo bằng tổng byte UTF-8 của từng dòng JSON. Không phải kích thước Delta, không cộng vào 5–7 GB nguồn thật.

## 3. Chạy với bảng thật đã được TV2 bàn giao

Chỉ chạy khi đã có silver.fact_events và silver.source_progress trong đúng catalog, không có writer đồng thời và lô có sự kiện Silver hợp lệ. Dùng batch_id thực tế thay cho BATCH_ID. Với cụm đã được TV1 cấp quyền, đổi local thành cluster từ máy master.

```bash
python scripts/submit.py local pipelines/sessions/reconstruct_sessions.py --batch-id BATCH_ID
```

Chương trình kiểm tra UTC, cờ session_missing, định danh, nguồn, ngày, loại sự kiện và coverage. Trùng event_id trong Silver là lỗi cần TV2 xử lý. Lô không có dòng Silver báo lỗi để phân biệt gõ sai ID với lô rỗng đã xác nhận. Orchestrator bỏ qua lô rỗng hợp lệ. Kiểm tra toàn vẹn hiện quét Silver, cần đo chi phí trước khi dùng lặp lại trên cụm.

| Khóa trong JSON | Ý nghĩa |
|---|---|
| batch_events, missing_session_events | Tổng số dòng và số dòng thiếu phiên trong lô |
| history_events | Dòng lịch sử đủ khóa của các phiên bị lô tác động |
| tied_events | Dòng thuộc nhóm trùng thời điểm trong một phiên |
| transitions | Chuyển tiếp liền kề có thứ tự rõ |
| touched_sessions | Số phiên bị tác động |
| finalized, censored | Phiên đủ và chưa đủ coverage |

## 4. Hàm dùng lại cho ANA05

```python
from pipelines.sessions.reconstruct_sessions import prepare, validate, ordered_events, session_frame

events = prepare(spark.table("silver.fact_events"))
progress = spark.table("silver.source_progress")
validate(events, progress)
ordered = ordered_events(events, batch_id)
sessions = session_frame(ordered, progress, batch_id)
```

Bỏ đối số batch_id tại ordered_events để dựng toàn bộ lịch sử. Sắp bằng event_time, event_id, dùng lag tính khoảng cách giây và đánh dấu chuyển tiếp. Không nối tắt qua thời điểm trùng. Không collect toàn tập trên driver. Chỉ verifier với fixture nhỏ mới lấy các dòng mẫu về Python.

Đầu ra sessions là DataFrame 17 cột trong bộ nhớ. Lệnh riêng ANA04 không ghi bảng, không publish. Giữ nguyên điểm vào build_sessions.py đang chờ ANA05–06 và ANA12 để DAG không báo thành công khi chưa có entity bền vững. Khi triển khai ghi, dùng lại các hàm trên, bổ sung khóa thay đổi chỉ do coverage, xử lý dòng cũ và MERGE theo contract.
