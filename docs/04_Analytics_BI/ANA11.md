# ANA11 · Hoạt động theo giờ UTC

`gold.hourly_behavior` có một dòng cho mỗi tổ hợp run, nguồn, ngày phát sinh sự kiện, giờ UTC (0–23) và loại sự kiện có dữ liệu. Cả ngày và giờ lấy từ `event_time`. Phiên qua nửa đêm đóng góp vào từng giờ thực tế.

| Chỉ số | Cách tính |
|---|---|
| event_count | Số dòng Silver trong nhóm, kể cả dòng thiếu mã phiên. |
| distinct_sessions | Số khóa phiên ANA04 khác nhau có giá trị trong nhóm. Nếu tất cả đều thiếu mã phiên thì bằng 0. |
| missing_session_events | Số dòng không tạo được khóa phiên do mã phiên rỗng hoặc NULL. |

Khi tổng hợp lên ngày, có thể cộng số sự kiện. Muốn đếm phiên duy nhất cả ngày phải tính lại distinct trên khóa gốc vì cùng phiên có thể xuất hiện ở nhiều giờ và loại hành động. Purchase là sự kiện mua, không đại diện cho số đơn hàng.

Ví dụ xem lưu lượng theo giờ trên snapshot đã công bố:

```sql
SELECT run_id, source_id, event_date, hour_of_day,
       SUM(event_count) AS events,
       SUM(missing_session_events) AS missing_session_events,
       SUM(CASE WHEN event_type = 'purchase' THEN event_count ELSE 0 END) AS purchase_events
FROM gold.v_hourly_behavior
GROUP BY run_id, source_id, event_date, hour_of_day
ORDER BY source_id, event_date, hour_of_day;
```

Xem [chạy thử sáu bảng Gold và kiểm tra kết quả](ANA09_11.md).
