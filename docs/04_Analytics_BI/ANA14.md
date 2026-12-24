# ANA14 · Dựng dashboard nghiệp vụ từ Gold

**Trạng thái ngày 23/12/2026** Đã triển khai dashboard Superset sáu tab và 14 biểu đồ, đọc trực tiếp bốn dataset Gold. Dashboard giữ trạng thái Draft vì Gold chưa có bản công bố. Dashboard Silver riêng đã hiển thị dữ liệu thật. Xem [bằng chứng triển khai](SUPERSET_20261223.md). Dùng kết nối Spark Thrift của TV1. Chạy [kiểm tra ANA13](../../dashboard/ana13_smoke.sql) trước khi tạo bốn virtual dataset từ [các truy vấn ANA14](../../dashboard/ana14_business.sql). Mỗi truy vấn tạo một dataset. Giữ run_id trong phần kiểm tra để tránh ghép số của hai lần publish. Không upload file.

| Tab | Dataset | Chart và bộ lọc |
|---|---|---|
| Tổng quan | Câu 1 | Tổng event, tỷ lệ event có mã phiên, biểu đồ theo giờ UTC, thời điểm publish. Lọc source_id, event_date và event_type. |
| Chuyển đổi | Câu 2 | Phễu N1 → N2 → N3, tỷ lệ chuyển đổi, số cặp mất ở mỗi bước, bỏ giỏ, mua trực tiếp. Lọc source_id, session_date, category_code. |
| Sản phẩm | Câu 3 | Bảng sản phẩm có is_low_conversion = true, sắp conversion_gap tăng dần. Hiện ngày, nguồn, nhóm, sản phẩm, viewed_pairs, conversion_rate và category_conversion_rate. Giữ đúng từng ngày và nguồn. |
| Hành trình | Câu 4 và câu 1 | Heatmap từ from_event đến to_event theo SUM(transition_count), chỉ lọc nguồn. Dùng câu 1 cho biểu đồ hoạt động theo giờ. Không áp bộ lọc ngày hay nhóm lên transition. |

## Metrics cho Superset

Dùng định dạng phần trăm cho tỷ lệ. Tính tỷ lệ sau khi lọc, tránh lấy trung bình các tỷ lệ theo ngày. Giá trị NULL thể hiện thiếu mẫu số.

| Chỉ số | Biểu thức SQL |
|---|---|
| Event có mã phiên | SUM(events_with_session) / NULLIF(SUM(event_count), 0) |
| N1, N2, N3 | SUM(n1), SUM(n2), SUM(n3) theo từng bước |
| View sang cart | SUM(n2) / NULLIF(SUM(n1), 0) |
| Cart sang purchase theo phễu | SUM(n3) / NULLIF(SUM(n2), 0) |
| Chuyển đổi toàn phễu | SUM(n3) / NULLIF(SUM(n1), 0) |
| Mất trước giỏ, sau giỏ | SUM(lost_before_cart), SUM(lost_after_cart) |
| Mua ngoài chuỗi | SUM(direct_purchase_pairs) |
| Bỏ giỏ | SUM(abandoned_pairs) / NULLIF(SUM(cart_pairs), 0) |

Giỏ có thể thiếu view nên cart_pairs khác N2. Không cộng distinct_sessions qua các giờ hoặc loại sự kiện. Để kiểm tra số phiên thực, chạy [SQL Silver](../../scripts/audit_session_handoff.sql) và ghi rõ phiên bản nguồn. Chỉ đưa số phiên lên cùng màn hình Gold khi đối chiếu được cùng snapshot. Không trình bày dữ liệu Silver đang cập nhật như một phần của lần publish trước.

## Kiểm tra sau khi làm mới

1. Chạy `spark-submit --master 'local[2]' --deploy-mode client --conf spark.eventLog.enabled=false --conf spark.hadoop.fs.defaultFS=file:/// scripts/verify_bi_views.py` với Spark 3.5.7. Bài kiểm tra dùng fixture trong results/ana09_11 và định nghĩa view từ contract. Chỉ thay con trỏ trong catalog tạm local.
2. Fixture ban đầu có 10 sự kiện, N1/N2/N3 bằng 4/3/1, bỏ giỏ 2/3, 6 chuyển tiếp. Sau E11 có 11 sự kiện, 4/3/2, bỏ giỏ 1/3, 7 chuyển tiếp. Snapshot chưa publish phải ẩn. Nếu có hai con trỏ business, dừng đối soát KPI.
3. Trên cụm, ghi lại run_id và số từ SQL Lab trước khi TV2 đổi con trỏ. Tắt cache hoặc ép refresh sau publish. Đối chiếu cùng nguồn, khoảng ngày, nhóm hàng trên dashboard với SQL Lab. Lưu ảnh, run_id, giờ UTC và cấu hình export đã loại thông tin xác thực. Số liệu fixture không dùng làm tiêu chí số lượng trên cụm.
