# Đối chiếu 30 chỉ số ANA02 với hợp đồng nhóm

Giữ mã khảo sát để truy vết. Chỉ dùng chỉ số cùng đơn vị khi so sánh. Không chuyển 6,81% phiên có mua hoặc 3,12417% phiên đủ ba bước thành conversion_rate chính thức. Các KPI cần truy vấn Silver chỉ dùng kiểm chứng nội bộ. BI production chỉ truy vấn view đã công bố.

## Phép tính chính thức

T là một cặp session_key và product_key trong phiên finalized. N1 là số T có View. N2 là số T có Cart sau View. N3 là số T mua sau Cart hợp lệ. Dùng session_date UTC. Tỷ lệ lưu từ 0 tới 1, hiển thị % tại BI, mẫu số 0 trả NULL. Luôn tính lại từ tổng tử và mẫu khi gộp ngày.

| ANA02 | Quyết định triển khai |
|---|---|
| K01 | Tổng event_count trên v_hourly_behavior, kể cả thiếu phiên. |
| K02 | Đếm user_key phân biệt từ fact_events. Không có thẻ Gold tương ứng. |
| K03 | Đếm session_key từ fact_sessions. Không cộng distinct_sessions qua giờ. |
| K04 | Đếm product_key của dim_products cho toàn lịch sử. Lọc kỳ cần fact_events. |
| K05 | Trung bình duration_seconds trên fact_sessions. |
| K06 | Tổng event_count trên fact_sessions chia số phiên. |
| K07 | Dùng viewed_pairs = N1 trong phễu chính, đổi đơn vị từ phiên sang T. |
| K08 | cart_after_view_pairs = N2. |
| K09 | purchased_after_cart_pairs = N3. |
| K10 | view_to_cart_rate = N2/N1. |
| K11 | cart_to_purchase_rate = N3/N2. |
| K12 | conversion_rate = N3/N1. |
| K13 | VP không bắt buộc Cart vẫn là khảo sát riêng từ timestamp ở fact_events. |
| K14 | Tỷ lệ phiên có mua từ has_purchase tại Silver. |
| K15 | Rời trước Cart = 1 − N2/N1. |
| K16 | Rời sau Cart hợp lệ = 1 − N3/N2. |
| K17 | cart_pairs gồm mọi T finalized có Cart, kể cả thiếu View. |
| K18 | abandoned_pairs = cart_pairs − purchased_after_any_cart_pairs. |
| K19 | abandonment_rate = K18/K17. Không dùng cửa sổ 6 giờ. remove_pairs báo riêng. |
| K20 | Khảo sát Cart trước mua đầu khác direct_purchase_pairs. Chính thức đếm T có Purchase mà thiếu chuỗi VCP. |
| K21 | viewed_pairs theo sản phẩm và ngày bắt đầu phiên. |
| K22 | Chính thức dùng purchased_after_cart_pairs. VP cùng sản phẩm của ANA02 cần tính riêng. |
| K23 | conversion_rate theo sản phẩm dùng N3/N1, không dùng VP/V. |
| K24 | category_conversion_rate = tổng N3 / tổng N1 của danh mục cùng nguồn và ngày, bao gồm sản phẩm đó. |
| K25 | conversion_gap = conversion_rate − category_conversion_rate. Đánh dấu khi gap âm và viewed_pairs ≥ 100 theo config. Không đảo dấu hay áp ngưỡng tháng. |
| K26 | Giá trị quan sát chỉ phân tích riêng theo nguồn từ price_valid và purchase. Không coi là doanh thu. |
| K27 | Trung vị thời gian đến mua cần mốc gốc từ fact_events, không có sẵn trên Gold. |
| K28 | P95 tương tự K27. Không lấy trung bình phân vị. |
| K29 | Dùng transition_count từ v_customer_journey chia tổng theo source_id, from_event trong run. Dùng hành trình đầy đủ, không cắt tại mua đầu. |
| K30 | v_hourly_behavior nhóm theo giờ phát sinh và event_type. Tỷ lệ mua theo giờ bắt đầu phiên cần fact_sessions riêng. |

## SQL đối soát trên view

```sql
SELECT source_id, SUM(viewed_pairs) AS n1,
       SUM(cart_after_view_pairs) AS n2, SUM(purchased_after_cart_pairs) AS n3,
       CAST(SUM(purchased_after_cart_pairs) AS DOUBLE) / NULLIF(SUM(viewed_pairs),0) AS cr
FROM gold.v_funnel_daily GROUP BY source_id;
```

Mẫu chung gộp hai nguồn cho CR = 1/4 trước E11 và 2/4 sau E11. Câu SQL trên tách theo nguồn, nên cộng số đếm trước khi đối chiếu gộp. Không dùng trung bình hai tỷ lệ.
