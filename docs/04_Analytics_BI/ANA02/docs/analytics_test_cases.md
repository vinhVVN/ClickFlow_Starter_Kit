# ANA02 · Ca kiểm tra và tiêu chí nghiệm thu

**ClickFlow Lakehouse · TV3 · Đặng Minh Tài**<br>
Bằng chứng là [notebook đã chạy](../notebooks/02_kpi_validation_da_chay.ipynb). V, C, P viết tắt cho View, Cart, Purchase. Dấu → chỉ thời gian tăng, dấu = chỉ cùng timestamp. Mặc định cùng phiên và sản phẩm. [Quy tắc](business_rules.md) · [Chỉ số](kpi_dictionary.md)

## Kiểm tra đã có bằng chứng

Ô 02 kiểm tra tập ID của các cờ VP, VCP và hai cận trên, cùng danh sách phiên đầu ra. Bảng ghi lại từng trường hợp của bộ dữ liệu nhỏ. Các ô 01 và 03–08 thực hiện đối soát trên tháng 10.

| ID | Đầu vào hoặc phép kiểm | Kết quả đã đối chiếu | Ô |
|---|---|---|---|
| TC01 | V → C → P | Có VP và VCP | 02 |
| TC02 | V → P | Có VP, thiếu VCP | 02 |
| TC03 | V = C → P | Có VP, chỉ có VCP nếu nới thứ tự | 02 |
| TC04 | P → V → C → C → P | VCP hợp lệ một lần | 02 |
| TC05 | C → V → P | Có VP, thiếu VCP | 02 |
| TC06 | V → C = P | Có VP, VCP chỉ đạt ở cận trên | 02 |
| TC07 | V = P | VP chỉ đạt ở cận trên | 02 |
| TC08 | Chỉ có P | Không có VP hoặc VCP | 02 |
| TC09 | Dòng V thiếu mã phiên | Không tạo phiên thứ chín | 02 |
| TC10 | Hai người dùng cùng mã x | Giữ hai phiên khác nhau | 02 |
| TC11 | Đối soát 12 mốc EDA | 12/12 khớp, gồm 42.448.764 dòng và 9.244.770 phiên | 01 |
| TC12 | Kiểm tra quan hệ tập con | 288.767 ≤ 569.876 ≤ 9.243.001 và 288.767 ≤ 627.923 ≤ 629.560 | 03 |
| TC13 | Mua theo T | 690.372 T có mua, trong đó 688.130 T mua sau xem | 04 |
| TC14 | Phân hoạch cặp giỏ trong 6 giờ | 628.207 = 627.132 + 1.075 + 0 và 627.132 = 303.524 + 323.608 | 05 |
| TC15 | Tập chung 7 cửa sổ | 605.202 cặp mỗi cửa sổ, số chưa mua không tăng khi H tăng | 05 |
| TC16 | Tăng ngưỡng 10 đến 1.000 | Số sản phẩm và độ bao phủ không tăng | 06 |
| TC17 | P99,9 | Loại thử 9.078 phiên trên 69 sự kiện | 07 |
| TC18 | Tổng hợp 7 tỷ lệ chính | Các tỷ lệ có giá trị đều nằm trong [0%, 100%] | 08 |

## Ca nghiệm thu đề xuất cho triển khai Silver và Gold

Các ca sau có kết quả kỳ vọng. Notebook hiện tại chưa chạy từng tình huống này thành kiểm thử riêng.

| ID | Dữ liệu thử | Kết quả kỳ vọng |
|---|---|---|
| TC19 | V(A) → C(B) → P(C) | S đạt VCP, không T nào đạt VP |
| TC20 | C(A) → C(A) → P(B), đủ 6 giờ | Một T bỏ giỏ cho A |
| TC21 | C rồi P đúng 6 giờ sau, đủ quan sát | Đạt mua trong cửa sổ, K18 không tăng |
| TC22 | C rồi P trễ 6 giờ 1 giây, đủ quan sát | K18 tăng 1 |
| TC23 | C lúc 18:00 UTC ngày 31/10 | Hết cửa sổ đúng mốc loại trừ, tách khỏi K17 |
| TC24 | C = P, không có P sau, đủ quan sát | Mơ hồ, loại khỏi K17 và K18 |
| TC25 | C = P rồi thêm P sau 5 phút, đủ quan sát | K17 tăng 1, K18 không tăng |
| TC26 | V lúc 23:55, P lúc 00:05 ngày sau | Một phiên ở ngày đầu, thời gian mua 600 giây |
| TC27 | Sản phẩm không có View | K23 NULL |
| TC28 | Danh mục chỉ có một sản phẩm | K24 và K25 NULL, loại khỏi xếp hạng |
| TC29 | Sản phẩm có 99 và 100 phiên xem | Chỉ sản phẩm 100 đạt ngưỡng, vẫn phải kiểm tra mức chuẩn |
| TC30 | Hai nguồn có cùng user_id, session và product_id | Hai S và hai T riêng |
| TC31 | Nạp lại cùng event_id ở cùng nguồn | Số dòng và KPI giữ nguyên |
| TC32 | Hai lần xem nội dung giống nhau, ID nguồn khác nhau | Hai sự kiện, một phiên xem nếu cùng S |
| TC33 | Purchase đến muộn nhưng event_time sau Cart 10 phút | Tính lại T và kỳ liên quan, chuyển từ chưa mua sang đã mua nếu đủ quan sát |
| TC34 | V → V → C → P → P | Cắt ở P đầu, ba hành động trước mua, tỷ lệ V → C là 1/2 |
| TC35 | Phiên 69 và 70 sự kiện | Chỉ phiên 70 bị gắn cờ, cả hai được giữ trong báo cáo chính |
