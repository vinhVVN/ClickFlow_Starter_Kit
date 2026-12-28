# Hợp đồng TV2 → TV3 → TV4

## Đầu vào do TV2 ghi

`silver.fact_events` có 18 cột theo thứ tự dưới đây. Một dòng hợp lệ cho mỗi event_id. Ràng buộc nghiệp vụ do job xác minh.

| Trường | Kiểu | Xử lý |
|---|---|---|
| event_id | STRING | ID bất biến qua retry. Khác ID dù trùng nội dung vẫn giữ. |
| source_id | STRING | multi_category hoặc cosmetics |
| event_time | TIMESTAMP | UTC theo thời gian gốc |
| event_date | DATE | Ngày UTC của sự kiện |
| event_type | STRING | view, cart, remove_from_cart, purchase |
| product_id | BIGINT | Số nguyên bắt buộc |
| category_id | BIGINT | Có thể thiếu, không chuyển qua số thực |
| category_code | STRING | Thiếu dùng unknown |
| brand | STRING | Thiếu dùng unknown |
| price | DECIMAL(18,4) | Thiếu, âm hoặc lỗi thành NULL. Giá 0 hợp lệ. |
| user_id | BIGINT | Số nguyên bắt buộc |
| user_session | STRING | Trim, rỗng thành NULL |
| user_key | STRING | nguồn + dấu hai chấm + user_id dạng thập phân |
| product_key | STRING | nguồn + dấu hai chấm + product_id dạng thập phân |
| session_missing | BOOLEAN | Khớp trạng thái thiếu mã phiên |
| price_valid | BOOLEAN | Sai khi giá vô hiệu, giữ event |
| batch_id | STRING | ID lô ổn định từ manifest |
| ingested_at | TIMESTAMP | UTC lúc ingest, mẫu ETL04 dùng NULL |

`silver.source_progress` có source_id STRING, coverage_start TIMESTAMP, complete_through TIMESTAMP, updated_at TIMESTAMP. Tối đa một hàng mỗi nguồn. Coverage liên tục từ đầu bao gồm tới cuối loại trừ. Không thay bằng max event_time. Thiếu dữ liệu coverage thì phiên bị kiểm duyệt biên (is_censored=true).

## Định danh và thứ tự

Sự kiện thiếu phiên vẫn đi vào thống kê theo giờ. Với mã phiên có dữ liệu sau chuẩn hóa, áp dụng trên Spark SQL:

```sql
SELECT sha2(to_json(array(source_id, CAST(user_id AS STRING), trim(user_session))),256) AS session_key
FROM silver.fact_events WHERE session_missing = false;
```

Ví dụ Multi-category, người dùng 1, phiên s1 cho JSON `["multi_category","1","s1"]`. Mã kỳ vọng là `02b7df3ef9b715733cc97db926b9527eb2daa6a24849c5d652ea52676a76d101`. Không thêm cột vào bảng TV2. Cùng s1 ở Cosmetics cho khóa khác. Hàm Spark trong ANA04 còn xử lý khoảng trắng Unicode ở biên như helper Python.

Cửa sổ sắp theo event_time rồi event_id. ID chỉ cố định thứ tự khi hiển thị. Nếu một trong hai đầu chuyển tiếp có nhiều dòng cùng thời điểm, bỏ chuyển tiếp ấy, không nối tắt. Phễu chỉ nhận bước sau có timestamp lớn hơn.

## Bàn giao

TV3 xây DataFrame 17 cột theo silver.fact_sessions. TV4 lấy tiền tố ba sự kiện ở fact_events, loại đồng hạng cắt ngang cutoff và phiên đã mua trong tiền tố. Nhãn tương lai chỉ xác định khi đủ coverage. Không đưa thời lượng cuối phiên, tổng hành vi hay cờ mua toàn phiên vào feature. Dữ liệu production trao đổi qua bảng Delta.
