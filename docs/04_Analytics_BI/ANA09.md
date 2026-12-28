# ANA09 · Sản phẩm có tỷ lệ chuyển đổi thấp

Mỗi dòng `gold.product_performance` ứng với một run, nguồn, ngày bắt đầu phiên UTC và sản phẩm. Hàm `product_performance` dùng cùng các cặp phiên–sản phẩm đã chốt với ANA07. Danh mục và thương hiệu lấy từ `silver.dim_products` tại lần chạy.

- N1 là số cặp có xem. N2 cần thêm giỏ sau xem, N3 cần mua sau bước giỏ hợp lệ. Mua thiếu chuỗi được đếm riêng.
- Tỷ lệ chuyển đổi là N3/N1. Mốc so sánh của danh mục là tổng N3 chia tổng N1 cùng nguồn và ngày, gồm chính sản phẩm đang xét. Mẫu số bằng 0 cho NULL.
- `conversion_gap` bằng tỷ lệ sản phẩm trừ tỷ lệ danh mục. Cờ bật khi gap âm và N1 đạt `analytics.minimum_viewed_pairs` (mặc định 100). Đây là tín hiệu để khảo sát, chưa xác định nguyên nhân.
- `product_dropoffs` tính số cặp rơi ở hai bước bằng N1−N2 và N2−N3. Tỷ lệ mất tương ứng chia cho N1 và N2. Các chỉ số dẫn xuất này không thêm cột vào bảng.

Sau khi TV2 công bố, truy vấn sau ưu tiên sản phẩm có nhiều lượt xem và chênh lệch âm lớn.

```sql
SELECT source_id, session_date, product_key, category_code, viewed_pairs,
       viewed_pairs - cart_after_view_pairs AS lost_before_cart,
       cart_after_view_pairs - purchased_after_cart_pairs AS lost_after_cart,
       100 * conversion_gap AS gap_percentage_points
FROM gold.v_product_performance
WHERE is_low_conversion
ORDER BY viewed_pairs DESC, conversion_gap ASC, source_id, session_date, product_key;
```
