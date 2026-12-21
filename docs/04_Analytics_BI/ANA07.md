# ANA07 · Ordered Conversion Funnel

Đặng Minh Tài · TV3 · P0 · WBS M46 · 20/12/2026 · **Đạt kiểm thử local**

## Kết quả trên dữ liệu kiểm thử

Chỉ xét cặp cùng phiên, cùng sản phẩm và đã chốt. Bước sau phải muộn hơn bước trước. Bảng ngày gồm 10 cột, bảng theo danh mục gồm 11 cột.

| Nguồn | N1/N2/N3 ban đầu | Sau E11 | Mua thiếu chuỗi |
|---|---|---|---|
| multi_category | 3/2/1 | 3/2/2 | 1 |
| cosmetics | 1/1/0 | 1/1/0 | 0 |
| Tổng | 4/3/1 | 4/3/2 | 1 |

Tỷ lệ toàn phễu tăng từ 25% lên 50%. View → Cart giữ 75%. Cart → Purchase tăng từ 1/3 lên 2/3. S3 mua khác sản phẩm đã xem nên không vào N3. ETL12 xem mục ANA07 trong tài liệu bàn giao để gọi đúng job local.

## Kiểm chứng

- Bảng phụ trách gồm `gold.funnel_daily`, `gold.funnel_by_category`.
- Điểm đọc mã nguồn trong pipelines/ là build_gold_analytics.py · finalized_pairs và funnel.
- Mở [initial.json](../../results/ana05_08/initial.json), [late.json](../../results/ana05_08/late.json) và [retry.json](../../results/ana05_08/retry.json) để kiểm tra riêng đầu ra ANA07 ban đầu, sau sự kiện đến muộn và sau khi chạy lại.
- Xem [hướng dẫn chạy và bàn giao](ANA05_08.md) và [log tích hợp](../../results/ana05_08/delta.log). Các log unit, ana04, edges, scale, window và audit nằm cùng thư mục.
- Từ thư mục gốc của repo chạy `python scripts/audit_ana05_08.py` để đối soát các bản ghi đính kèm hoặc `bash scripts/test_ana05_08.sh` để tái lập toàn bộ.

Kiểm thử dùng fixture và dữ liệu tổng hợp. Chạy cluster và công bố toàn bộ Gold thuộc giai đoạn sau.
