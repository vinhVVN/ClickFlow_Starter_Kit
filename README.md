# ClickFlow Lakehouse — Starter Kit V1.0
Bộ khởi tạo cho đồ án 15–29/12/2026. Đây là thiết kế và starter, không phải hệ thống đã được triển khai hoàn chỉnh. Không có dataset thật 5–7 GB; chỉ fixture giả lập nhỏ. Các file config là ứng viên cần TV1 xác nhận. Các job TODO cố ý không trả success khi chưa triển khai.

## Bắt đầu
1. Nhóm trưởng mở `docs/01_Master/PROJECT_MASTER.docx` và `PROJECT_MASTER.md`. Thống nhất vai trò, version, source, contract vào 16/12.
2. Thành viên nhận Word và Markdown đúng vai trò trong `docs/02_Infrastructure`, `03_Data_Pipeline`, `04_Analytics_BI`, `05_Machine_Learning`. Đọc `docs/06_Developer_Kit/DEVELOPER_GUIDE` để chạy kit.
3. Nạp AI: master MD, AI_INSTRUCTIONS, DATA_CONTRACT, TECH_STACK, INTEGRATION_GUIDE, PROJECT_PLAN, TASK_REGISTER, TEST_CASES, ROLE của mình. Thêm code/config mới nhất và task đang làm. `AGENTS.md` là entry cho agent có repo. Không nạp dataset lớn/secrets.
4. Chạy từ root: `python -m unittest discover -s tests -v`; `python scripts/inspect_source.py --input tests/fixtures/multi.csv`. Sau khi Spark sẵn sàng chạy smoke/init theo role guide. Các test Python là oracle, không xác nhận hệ thống Spark.
5. Git: dùng một repo chung, develop/main/feature branches. Đừng commit data lớn, secret, log riêng hoặc môi trường runtime. MD/contract/config là source of truth; Word là snapshot cùng nội dung của 6 guide. Cập nhật CHANGELOG khi đổi.

Đọc `docs/01_Master/TASK_REGISTER.md` (task + dependency), `DATA_CONTRACT.md` và `contracts/tables.json` / SQL. Tài liệu Word riêng chỉ để dễ đọc, không tách thành bốn kiến trúc. `docs/01_Master/REFERENCES.md` có links nguồn. Kết quả kiểm thử kit ở `QA_REPORT.md`.
