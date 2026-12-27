# ANA17 – Phân tích hành vi mua trên ClickFlow

Đặng Minh Tài, TV3. Dữ liệu Cosmetics từ ngày 01/10/2019 đến hết 27/02/2020 UTC. Kết quả được kiểm tra ngày 27/12/2026. Câu hỏi kinh doanh là nên ưu tiên cải thiện chuyển đổi ở đâu khi giữ nguyên lượt truy cập.

## Dòng dữ liệu và định nghĩa

TV3 đọc silver.fact_events và silver.source_progress. Khóa phiên kết hợp nguồn, người dùng và mã phiên gốc đã bỏ khoảng trắng. Một phiên chỉ được chốt khi cả hai đầu cách biên dữ liệu ít nhất 30 phút. TV3 cập nhật fact_sessions, fact_session_products và dim_products trước khi dựng sáu bảng Gold. TV2 kiểm tra và đổi con trỏ business. Superset lấy dữ liệu qua Thrift và các view của bản đã công bố.

- [ANA01–03](ANA03/README.md) mô tả thiết kế và đơn vị đo. [ANA04](ANA04.md), [ANA05](ANA05.md) và [ANA06](ANA06.md) trình bày phiên và sản phẩm.
- [ANA07](ANA07.md) và [ANA08](ANA08.md) quy định thứ tự sự kiện và giỏ chưa mua. [ANA09](ANA09.md), [ANA10](ANA10.md), [ANA11](ANA11.md) lần lượt phân tích sản phẩm, chuyển bước và thời gian.
- [ANA12–13](ANA12_13.md) giải thích cập nhật và kết nối. [ANA14](ANA14.md) mô tả dashboard. [ANA15](ANA15.md) lưu benchmark. [ANA16](ANA16.md) hướng dẫn chạy lại bộ thử YARN.

## Phát hiện và cách đo

Số sự kiện là 20.419.754. Có 4.559 sự kiện thiếu mã phiên. Trong 8.210.066 cặp phiên và sản phẩm có lượt xem, 912.440 thêm giỏ sau xem và 139.830 mua sau cả hai bước. Tỷ lệ đủ chuỗi 1,70% chỉ đo cặp xem đủ điều kiện. Có thêm 1.120.756 cặp có mua nhưng thiếu chuỗi. Ưu tiên xác minh log và luồng mua nhanh trước khi gán toàn bộ phần giảm cho giao diện.

4.156.439 trên 4.775.224 cặp có giỏ chưa mua sau lần thêm đầu tiên trong cùng phiên. Nhóm thiếu danh mục chiếm 98,99% số cặp chưa mua. Phân nhóm theo hành vi phù hợp hơn việc xếp ngân sách theo mã hàng ở thời điểm này. Chia ngẫu nhiên người dùng đã đồng ý nhận tin thành nhóm không nhắc, nhắc sau 15 phút và nhắc sau 60 phút. Không gửi nếu đã mua. Đo tỷ lệ người mua trong 24 giờ theo phân nhóm ban đầu, lợi nhuận tăng thêm và tỷ lệ hủy nhận tin. Đây là đề xuất thử nghiệm.

11 giờ UTC có nhiều sự kiện mua nhất, còn 19 giờ UTC có nhiều hoạt động nhất. Thử hai khung giờ bằng một thử nghiệm riêng để tránh nhầm ảnh hưởng thời gian với tác động nhắc giỏ.

## Kịch bản demo

1. Đăng nhập Superset cổng 8090 và mở /superset/dashboard/tv3-clickflow-business/. Đối chiếu run_id với [SQL Lab](../../dashboard/ana16_gold_qa.sql).
2. Lọc Cosmetics ngày 02/02/2020 UTC, so 156.196 sự kiện. Chọn apparel.glove để thấy phễu 175 → 29 → 7 và 97 trên 118 cặp có giỏ chưa mua.
3. Bỏ lọc, kiểm tra chuyển bước, giờ, nguồn, sản phẩm và làm mới Tổng quan. Tab Sản phẩm từng vượt 60 giây khi cụm bận, lần mở lại hiện 500 dòng.
4. Đối chiếu [kết quả thật](../../results/ana16/gold-qa.json) và [phép thử có kiểm soát](../../results/ana16/yarn-acceptance.json) riêng. Gói bàn giao có báo cáo Word, PDF, ảnh thật, YAML Superset đã loại cấu hình database, truy vấn, kế hoạch thực thi và bằng chứng đọc dữ liệu trước và sau công bố thử.
