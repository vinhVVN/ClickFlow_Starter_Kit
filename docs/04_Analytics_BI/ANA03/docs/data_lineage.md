# Từ sự kiện đến báo cáo

```mermaid
flowchart TD
    E["silver.fact_events"] --> K["ANA04 · khóa và thứ tự"]
    K --> S["ANA05 · fact_sessions"]
    B["silver.source_progress"] --> S
    K --> P["ANA06 · fact_session_products"]
    S --> P
    E --> D["ANA06 · dim_products"]
    P --> F["Phễu, giỏ và sản phẩm"]
    D --> F
    K --> J["Chuyển tiếp liền kề"]
    E --> H["Tương tác theo giờ UTC"]
    F --> G["6 snapshot cùng run_id"]
    J --> G
    H --> G
    G --> V["TV2 publish → view → Superset"]
```

## Quy tắc từng bước

1. Tính session_key theo hợp đồng cho mọi dòng đủ điều kiện. Từ khóa có trong batch, đọc lại toàn bộ lịch sử, kể cả các ngày trước. Không tách phiên vì qua nửa đêm hoặc khoảng trống 30 phút.
2. Nhóm theo session_key, nguồn, user_key. Lấy min và max event_time, ngày bắt đầu UTC, chênh lệch giây, số dòng từng loại và số product_key phân biệt. is_finalized đúng khi start ≥ coverage_start + 30 phút và end + 30 phút ≤ complete_through. is_censored là phủ định trong ANA04.
3. Nhóm theo session_key và product_key, giữ cả cặp chỉ có mua. Tìm View đầu, Cart đầu, Cart đầu sau View. first_purchase_after_cart_time phải sau Cart hợp lệ đó. first_purchase_after_any_cart_time chỉ cần sau Cart đầu bất kỳ. Không hoán đổi hai mốc.
4. Gán metadata không thiếu gần nhất theo thời gian và event_id tại snapshot cho mỗi product_key. Giữ source_id. Không coi giá là thuộc tính cố định.
5. Tổng hợp cặp finalized theo ngày bắt đầu phiên. Phễu danh mục và bỏ giỏ thêm category_code từ dimension. Sản phẩm thêm product_key và so với danh mục cùng nguồn, ngày. Journey đếm bước đi liền kề không mơ hồ. Hourly theo ngày phát sinh, giờ và loại hành động, gồm sự kiện thiếu phiên.
6. TV2 công bố snapshot hợp lệ. BI đọc view đã lọc. Nếu lệch số, đối chiếu run_id, coverage, số cặp, cờ chuyển đổi và cuối cùng là timestamp nguồn.

## Ví dụ dữ liệu mẫu

Phiên s3 xem 101 rồi mua 102. Cấp phiên có mua, nhưng cặp 101 thiếu Cart và Purchase, còn 102 chỉ có Purchase. Không cặp nào hoàn thành phễu. Ban đầu 10 sự kiện cho 4 phiên, 5 cặp và N1/N2/N3 = 4/3/1. E11 tới muộn mang thêm Purchase cho s2, kết quả kỳ vọng 4/3/2 mà không tạo phiên mới.
