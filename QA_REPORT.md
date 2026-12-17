# ClickFlow Starter Kit — biên bản kiểm tra v1.0

## Phạm vi bàn giao
- 6 bộ hướng dẫn (Master, Infrastructure, Data Pipeline, Analytics & BI, ML, Developer Kit) có cả DOCX và Markdown; thêm DOCX Data Contract và Task Register. Bản Word là snapshot để đọc; Markdown/config/contract đã duyệt là chuẩn khi phát triển.
- 21 bảng có schema/owner/grain/key và SQL DDL; 67 task có owner, hạn, dependency và đầu ra nghiệm thu.
- Config, XML, DAG mẫu, Spark submit/builder, staging/inspect/identity helper và fixture. Các job nghiệp vụ chưa triển khai được đánh dấu TODO; không giả success.

## Kiểm tra đã thực hiện
- 8 bản Word được render và kiểm tra bố cục; kiểm tra các cặp DOCX/MD và đường dẫn ảnh nhúng.
- `python -m unittest discover -s tests -v`: 9/9 test đạt trong môi trường tạo tài liệu (Python, không cần Spark).
- `python scripts/inspect_source.py --input tests/fixtures/multi.csv`: 7 dòng fixture, 717 bytes, đúng loại sự kiện.
- Kiểm thử Python gồm ID nguồn ổn định; CSV/GZ cùng identity; staging/giới hạn dung lượng; lỗi số cột; funnel 4/3/1 → 4/3/2 và retry; timestamp tie; ML prefix/label; contract/DDL; cú pháp Python/XML.

## Chưa được kiểm chứng / cần nghiệm thu trên máy nhóm
- Không có dataset thật 5–7 GB đi kèm. TV2 tải từ nguồn hợp lệ, xác minh dung lượng thô sau giải nén, checksum, giấy phép, schema, mốc thời gian, phần Cosmetics cụ thể; làm rõ cách giảng viên tính ngưỡng 5 GB. Fixture nhân tạo không tính vào dung lượng đề tài.
- Chưa cài, kết nối hoặc chạy bốn máy vật lý. Pin version trong `configs/versions.env`, IP/host/port, bộ nhớ, executor, storage, retention là ứng viên; TV1 kiểm chứng bằng smoke test và chốt trước khi ghép code.
- Chưa chạy Spark/Delta/Hive Metastore, Airflow, Kafka, Superset hay ML end-to-end. Các test Python là oracle cho logic; phải bổ sung integration tests và evidence thật. Không có kết quả benchmark hoặc model performance thật.
- Một số lựa chọn mới được khóa ở mức thiết kế V1.0: stable event ID dựa checksum raw + logical row, cohort theo session/product đã finalized, business snapshots và publication pointer, prediction prefix 3. Không thay đổi tùy tiện; nếu cần, lập PR và cập nhật CHANGELOG/contract/tests.

## Lệnh tái kiểm tra
```bash
python -m unittest discover -s tests -v
python scripts/inspect_source.py --input tests/fixtures/multi.csv
```
Sau khi cài đúng stack, TV1 thực hiện `scripts/smoke_delta.py`, khởi tạo bảng và kiểm tra SQL; TV2–4 hoàn thiện các job TODO theo ROLE guide. Gate 22/12 cần pipeline khép kín, gate 24/12 cần xử lý dataset thật 5–7 GB và BI/ML tích hợp.
