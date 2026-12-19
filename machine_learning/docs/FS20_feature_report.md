# Báo cáo bộ 20 đặc trưng (`FS20`)

- **Phạm vi:** REES46 Cosmetics — mốc `T = 5` (Train 10–12/2019: `446.939`, Val 01/2020: `157.376`, Test 02/2020: `150.623`, `base_rate = 12.36%`).
- **Quy trình chọn:** Rút gọn từ **60 đặc trưng** xuống **20 đặc trưng (`FS20`)** dựa trên 4 tiêu chí: không rò rỉ tương lai (*strictly ≤ cutoff*), loại hằng số/rỗng, loại cặp tương quan cao (`|Spearman| >= 0.8`), và giữ đủ 4 nhóm tín hiệu hành vi.

---

## 1. Mô tả 20 đặc trưng (`FS20`)

| STT | Tên đặc trưng | Nhóm | Mô tả ngắn |
|---:|---|---|---|
| 1 | `user_past_purchases` | Lịch sử user | Tổng số lần mua hàng của user trong các phiên trước đó. |
| 2 | `user_past_conv_rate` | Lịch sử user | Tỷ lệ chuyển đổi quá khứ (`past_purchases / past_sessions`). |
| 3 | `user_smoothed_conversion_rate` | Lịch sử user | Tỷ lệ chuyển đổi quá khứ có làm mượt (giảm nhiễu với user ít phiên). |
| 4 | `user_past_events` | Lịch sử user | Tổng số sự kiện tương tác của user trước phiên hiện tại. |
| 5 | `user_past_sessions` | Lịch sử user | Tổng số phiên đã kết thúc trước đó của user. |
| 6 | `user_sessions_30d` | Lịch sử user | Số phiên hoạt động của user trong 30 ngày gần nhất. |
| 7 | `hours_since_last_session` | Lịch sử user | Số giờ tính từ lần truy cập gần nhất trước phiên hiện tại (thiếu nếu khách mới). |
| 8 | `is_returning_user` | Lịch sử user | Cờ nhị phân: `1` nếu là khách quay lại, `0` nếu là khách mới. |
| 9 | `view_ratio` | Hành vi phiên | Tỷ lệ sự kiện `view` trong tổng số sự kiện trước cutoff. |
| 10 | `cart_count` | Hành vi phiên | Số lần thêm sản phẩm vào giỏ (`cart`) trước cutoff. |
| 11 | `remove_count` | Hành vi phiên | Số lần xóa sản phẩm khỏi giỏ (`remove_from_cart`) trước cutoff. |
| 12 | `cart_to_view_ratio` | Hành vi phiên | Tỷ lệ giữa số lần thêm giỏ và số lần xem sản phẩm trước cutoff. |
| 13 | `last_is_cart` | Hành vi phiên | Cờ nhị phân: `1` nếu sự kiện ngay tại cutoff là `cart`, ngược lại `0`. |
| 14 | `unique_products` | Hành vi phiên | Số lượng sản phẩm khác nhau mà khách đã tương tác trước cutoff. |
| 15 | `cart_event_value_proxy` | Sản phẩm & giá | Tổng giá trị ước lượng của các sự kiện thêm giỏ trước cutoff. |
| 16 | `cutoff_mean_price` | Sản phẩm & giá | Giá trung bình của các sản phẩm đã tương tác tới cutoff. |
| 17 | `max_popularity` | Sản phẩm & giá | Độ phổ biến cao nhất trong các sản phẩm xuất hiện trước cutoff. |
| 18 | `product_dwell_time` | Thời gian | Thời gian dừng xem trung bình trên sản phẩm trước cutoff (giây). |
| 19 | `elapsed_seconds` | Thời gian | Tổng thời gian từ sự kiện đầu tiên đến `cutoff_time` (giây). |
| 20 | `start_hour` | Thời gian | Giờ bắt đầu phiên theo UTC (`0–23`). |

---

## 2. Chất lượng dữ liệu & Tiền xử lý (tại `T = 5`)

- **Missing:** 18/20 cột đầy đủ 100%; chỉ 2 cột thiếu do nghiệp vụ là `hours_since_last_session` (**31.86%**, khách mới) và `product_dwell_time` (**27.86%**) → impute **chỉ fit trên Train**.
- **Lệch phân phối:** Các cột lịch sử & phổ biến lệch phải mạnh (`user_past_sessions` skew `73.53`, `user_past_events` `23.50`, `max_popularity` `4.86`) → áp dụng `log1p` + `StandardScaler` + mã hóa `sin/cos` cho `start_hour` với Logistic Regression (pipeline P3); giữ thang gốc cho mô hình cây.
- **Temporal Drift (Train → Val):** Hành vi nội phiên rất ổn định (`|z_shift| < 0.03`); lịch sử user tăng nhẹ tự nhiên theo thời gian tích lũy (`hours_since_last_session`: `+0.445`, `user_past_purchases`: `+0.260`).

---

## 3. Kết quả thực nghiệm trên tập Test (`T = 5`, `base_rate = 12.36%`)

| Mô hình | Test AP | AP Lift | ROC-AUC | F1 | Brier |
|---|---:|---:|---:|---:|---:|
| Logistic Regression (P3) | `0.24730` | `2.001x` | `0.69980` | `0.30955` | `0.10199` |
| Random Forest (3 seed) | `0.26921` | `2.178x` | `0.71683` | `0.32404` | `0.10069` |
| XGBoost (3 seed) | `0.27596` | `2.233x` | `0.72226` | `0.32732` | `0.10009` |
| **LightGBM (3 seed)** | **`0.27600`** | **`2.234x`** | `0.72162` | `0.32650` | `0.10011` |

- **Top-K Lift (`LightGBM`):** Top 5% phiên bắt được **15.26%** đơn hàng (`Lift = 3.05x`); Top 20% bắt được **42.41%** đơn hàng (`Lift = 2.12x`).
- **Ổn định trên mọi phân khúc:** Đạt Lift tốt ở cả khách mới (`1.79x`), khách cũ (`2.38x`), chưa có giỏ (`2.54x`) và đã có giỏ (`1.91x`).

---

## 4. Ghi chú hợp đồng ClickFlow

`FS20` là thực nghiệm nghiên cứu mở rộng (Cosmetics nhiều tháng, đề xuất hướng nâng cấp `v2`), tách biệt với schema production **`policy_version = 'v1'`** (10 feature nội phiên tại `T = 3`, Multi-category 10/2019 trong `gold.purchase_features`).
