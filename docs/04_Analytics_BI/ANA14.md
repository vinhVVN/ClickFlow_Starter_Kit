# ANA14 · Dựng dashboard nghiệp vụ từ Gold

## Kết quả trên Superset ngày 27/12/2026

Dashboard `/superset/dashboard/tv3-clickflow-business/` đã công bố trong Superset của nhóm. 14 biểu đồ đọc trực tiếp 4 dataset qua Spark Thrift Server, sử dụng 6 view Gold. Thống kê theo ngày dùng cả sự kiện thiếu phiên. Phễu và giỏ hàng dùng cặp phiên và sản phẩm đã chốt. Đơn vị thời gian là UTC.

| Trang | Cách đọc và phạm vi lọc |
|---|---|
| Tổng quan | 20.419.754 sự kiện, 99,98% có mã phiên, 1,70% chuyển đổi đúng chuỗi, 87,04% bỏ giỏ trong phiên. Nhận nguồn và ngày. |
| Phễu | Theo ngày và danh mục. Phân biệt mua đúng chuỗi, mua thiếu chuỗi và cặp dừng ở từng bước. |
| Phục hồi giỏ | 4.156.439 trên 4.775.224 cặp có giỏ chưa mua sau lần thêm đầu. Nhận nguồn, ngày và danh mục. |
| Sản phẩm | Cờ is_low_conversion, tối thiểu 100 cặp đã xem, so với danh mục cùng ngày. Sắp theo chênh lệch tăng dần, tối đa 500 dòng. |
| Hành trình | Bảng 16 kiểu chuyển bước chỉ nhận nguồn. Biểu đồ 24 giờ nhận nguồn và ngày. |
| Khuyến nghị | Nội dung tham chiếu cố định cho 01/10/2019 đến 27/02/2020, cần xem lại khi thay kỳ. |

Chạy [ba câu SQL Lab](../../dashboard/ana16_gold_qa.sql) riêng lẻ, so với [kết quả nghiệm thu](../../results/ana16/gold-qa.json). Tải lại dashboard rồi xác nhận thời điểm công bố và mã lô trước khi so sánh. Lần tải đầu của bảng sản phẩm vượt 60 giây. Lần thứ hai hiển thị 500 dòng. Khi cụm bận, kiểm tra Thrift và thử lại sau khi truy vấn trước kết thúc.

Bộ cài ngày 23/12 chỉ phục vụ khởi tạo. Kiểm tra dashboard đã publish trước khi tạo hoặc cập nhật biểu đồ để tránh trùng tên sau chỉnh sửa. Bản xuất ngày 27/12 trong gói bàn giao TV3 gồm cấu hình, đã loại thông tin kết nối.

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
