# ANA06 · Danh mục và cặp phiên–sản phẩm

Đặng Minh Tài · TV3 · P0 · WBS M45 · 20/12/2026 · **Đạt kiểm thử local**

## Kết quả trên dữ liệu kiểm thử

Ba sản phẩm theo nguồn, năm cặp duy nhất. Bảng danh mục có 8 trường, bảng cặp có 17 trường. Tổng số sản phẩm phân biệt theo từng phiên là 1 + 1 + 2 + 1 = 5. E11 cập nhật cặp S2–101 đã tồn tại.

| Nguồn | Sản phẩm | Cặp | Điểm đối soát |
|---|---|---|---|
| multi_category | 101, 102 | 4 | S3 xem 101 và mua 102 tạo hai cặp |
| cosmetics | 101 | 1 | Giữ remove_from_cart và tách 101 khỏi nguồn kia |

Metadata lấy theo trường gần nhất còn giá trị. Log edges kiểm tra trùng thời điểm, nhãn unknown và phiên thiếu mã.

## Kiểm chứng

- Bảng phụ trách gồm `silver.dim_products`, `silver.fact_session_products`.
- Điểm đọc mã nguồn trong pipelines/ là build_sessions.py · dimension và session_products.
- Mở [initial.json](../../results/ana05_08/initial.json), [late.json](../../results/ana05_08/late.json) và [retry.json](../../results/ana05_08/retry.json) để kiểm tra riêng đầu ra ANA06 ban đầu, sau sự kiện đến muộn và sau khi chạy lại.
- Xem [hướng dẫn chạy và bàn giao](ANA05_08.md) và [log tích hợp](../../results/ana05_08/delta.log). Các log unit, ana04, edges, scale, window và audit nằm cùng thư mục.
- Từ thư mục gốc của repo chạy `python scripts/audit_ana05_08.py` để đối soát các bản ghi đính kèm hoặc `bash scripts/test_ana05_08.sh` để tái lập toàn bộ.

Kiểm thử dùng fixture và dữ liệu tổng hợp. Chạy cluster và công bố toàn bộ Gold thuộc giai đoạn sau.
