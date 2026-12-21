# ANA05 · Phiên khách hàng

Đặng Minh Tài · TV3 · P0 · WBS M44 · 20/12/2026 · **Đạt kiểm thử local**

## Kết quả trên dữ liệu kiểm thử

Mỗi session_key có một dòng, đủ 17 cột. Hai nguồn có cùng user_id và user_session vẫn tạo khóa riêng. Bốn phiên đều đủ coverage trong fixture chuẩn.

| Phiên | Số sự kiện trước → sau E11 | Thời lượng (giây) | Sản phẩm |
|---|---|---|---|
| Multi S1 | 3 → 3 | 120 → 120 | 1 |
| Multi S2 | 2 → 3 | 180 → 360 | 1 |
| Multi S3 | 2 → 2 | 240 → 240 | 2 |
| Cosmetics S1 | 3 → 3 | 120 → 120 | 1 |

TV4 xem mục ANA05 trong tài liệu bàn giao. Chỉ lấy hành vi trong ba sự kiện đầu làm đặc trưng, tránh rò rỉ nhãn mua.

## Kiểm chứng

- Bảng phụ trách gồm `silver.fact_sessions`.
- Điểm đọc mã nguồn trong pipelines/ là build_sessions.py · build_sessions và reconstruct_sessions.py · session_frame.
- Mở [initial.json](../../results/ana05_08/initial.json), [late.json](../../results/ana05_08/late.json) và [retry.json](../../results/ana05_08/retry.json) để kiểm tra riêng đầu ra ANA05 ban đầu, sau sự kiện đến muộn và sau khi chạy lại.
- Xem [hướng dẫn chạy và bàn giao](ANA05_08.md) và [log tích hợp](../../results/ana05_08/delta.log). Các log unit, ana04, edges, scale, window và audit nằm cùng thư mục.
- Từ thư mục gốc của repo chạy `python scripts/audit_ana05_08.py` để đối soát các bản ghi đính kèm hoặc `bash scripts/test_ana05_08.sh` để tái lập toàn bộ.

Kiểm thử dùng fixture và dữ liệu tổng hợp. Chạy cluster và công bố toàn bộ Gold thuộc giai đoạn sau.
