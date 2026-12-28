# ANA10 · Hành trình khách hàng

`gold.customer_journey` đếm số lần chuyển bước theo run, nguồn, hành động trước và hành động sau. Mỗi lần xuất hiện được tính, kể cả bước lặp và hành động sau khi mua. Dữ liệu mô tả các bước đã quan sát của mọi phiên có khóa hợp lệ, gồm cả phiên chưa chốt.

Hàm `ordered_events` của ANA04 sắp xếp trong từng phiên theo thời gian UTC và event ID. Chỉ đếm hai sự kiện liền kề có thời gian tăng nghiêm ngặt và không trùng timestamp với sự kiện khác trong phiên. Ví dụ, với View → (Cart và Purchase cùng lúc) → View, cả ba lần chuyển đều bị loại. Không nối hai View qua nhóm mơ hồ.

Tổng khoảng cách giữa các sự kiện, kể cả khoảng cách 0, phải bằng thời lượng phiên trong ANA05. Phiên một sự kiện có thời lượng 0 và không có bước chuyển. Job đối chiếu cả hai chiều theo nguồn, khóa, thời điểm đầu và cuối, số sự kiện và thời lượng. Sai lệch sẽ dừng trước khi ghi Gold.

Để tính tỷ lệ đi từ một bước đến từng bước kế tiếp trên dữ liệu đã công bố:

```sql
SELECT run_id, source_id, from_event, to_event, transition_count,
       transition_count / SUM(transition_count) OVER
           (PARTITION BY run_id, source_id, from_event) AS transition_rate
FROM gold.v_customer_journey;
```
