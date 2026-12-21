# ANA08 · Cart Abandonment

Đặng Minh Tài · TV3 · P0 · WBS M47 · 20/12/2026 · **Đạt kiểm thử local**

## Kết quả trên dữ liệu kiểm thử

Bảng có 9 cột. Mẫu số gồm các cặp đã chốt có giỏ, kể cả giỏ thiếu lượt xem. Một lần mua muộn hơn giỏ đầu là đủ để tính đã mua. Tách số cặp có thao tác xóa khỏi giỏ.

| Trạng thái | Có giỏ | Đã mua sau giỏ | Chưa mua | Tỷ lệ bỏ giỏ | Có xóa |
|---|---|---|---|---|---|
| Ban đầu | 3 | 1 | 2 | 66,67% | 1 |
| Thêm E11 | 3 | 2 | 1 | 33,33% | 1 |
| Chạy lại | 3 | 2 | 1 | 33,33% | 1 |

E11 làm S2 chuyển thành đã mua. Cosmetics vẫn có một giỏ chưa mua. Phiên chưa đủ coverage không bị tính là bỏ giỏ. Xem window.log để đối chiếu thêm BR11 trong 6 giờ và edges.log cho điều kiện chốt của Gold. Hai phương pháp cho cùng số trên fixture này, có thể khác trên dữ liệu khác.

## Kiểm chứng

- Bảng phụ trách gồm `gold.cart_abandonment`.
- Điểm đọc mã nguồn trong pipelines/ là build_gold_analytics.py · abandonment và ana08_window.py · window_status.
- Mở [initial.json](../../results/ana05_08/initial.json), [late.json](../../results/ana05_08/late.json) và [retry.json](../../results/ana05_08/retry.json) để kiểm tra riêng đầu ra ANA08 ban đầu, sau sự kiện đến muộn và sau khi chạy lại.
- Xem [hướng dẫn chạy và bàn giao](ANA05_08.md) và [log tích hợp](../../results/ana05_08/delta.log). Các log unit, ana04, edges, scale, window và audit nằm cùng thư mục.
- Từ thư mục gốc của repo chạy `python scripts/audit_ana05_08.py` để đối soát các bản ghi đính kèm hoặc `bash scripts/test_ana05_08.sh` để tái lập toàn bộ.

Kiểm thử dùng fixture và dữ liệu tổng hợp. Chạy cluster và công bố toàn bộ Gold thuộc giai đoạn sau.
