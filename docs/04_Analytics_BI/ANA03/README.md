# ANA03 · Thiết kế phiên và Gold theo Starter Kit

Đặng Minh Tài · TV3 · ClickFlow Lakehouse · 18/12/2026

Căn cứ [GitHub ba67066](https://github.com/vinhVVN/ClickFlow_Starter_Kit/tree/ba670666ff41b4adf0135eaaf369bd374df1f8f6) và hợp đồng v1.0. Bản này thay thế thiết kế cũ 10 bảng. Dùng 3 bảng Silver, 6 bảng Gold và 6 view đã có. Không chạy SQL của ANA03 cũ.

| Tài liệu | Cách dùng |
|---|---|
| [Hợp đồng](docs/data_contract.md) | TV2, TV3 và TV4 thống nhất khóa, UTC và điều kiện hoàn tất |
| [Mô hình](docs/data_model.md) | Xem khóa và kiểu của chín bảng |
| [Truy vết](docs/data_lineage.md) | Kiểm tra các bước từ event đến BI |
| [Đối chiếu ANA02](docs/kpi_mapping.md) | Phân biệt chỉ số chính thức với các phép khảo sát |
| [Cập nhật và công bố](docs/storage_incremental_strategy.md) | Xử lý lô đến muộn và con trỏ công bố |
| [Silver](sql/silver_schema.sql) và [Gold](sql/gold_schema.sql) | Trích dẫn DDL dạng chú thích, chỉ dùng review |

## Quyết định tích hợp

- Định nghĩa máy đọc duy nhất là contracts/tables.json và contracts/create_tables.sql. Dùng scripts/init_tables.py do nhóm quản lý. Không tạo schema song song.
- Khóa phiên dùng mảng JSON ba chuỗi. Gắn coverage trên từng nguồn. KPI chuyển đổi đếm cặp phiên–sản phẩm đủ theo dõi. 30 phút là biên quan sát. 6 giờ là phân tích độ nhạy trước đây, không áp vào KPI bỏ giỏ chính thức.
- Không áp kết quả ANA01–02 của một cửa hàng cho cả hai nguồn. Dữ liệu mẫu tháng 10 của Cosmetics chỉ dùng kiểm thử.
- Cần TV1 xác nhận catalog thật, TV2 xác nhận Silver-ready và khoảng coverage thực, TV4 dùng cùng khóa. Việc đối chiếu kỹ thuật chưa thay thế phê duyệt của nhóm.

Đọc tiếp [hướng dẫn ANA04](../ANA04.md) trong cây mã nguồn. Bản ANA03 trích riêng có thể đọc độc lập.
