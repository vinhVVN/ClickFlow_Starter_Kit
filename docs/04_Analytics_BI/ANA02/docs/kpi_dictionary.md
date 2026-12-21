# ANA02 · Từ điển 30 KPI

**ClickFlow Lakehouse · TV3 · Đặng Minh Tài**<br>
Áp dụng [khóa dữ liệu](grain_definition.md) và [quy tắc nghiệp vụ](business_rules.md). Mốc tham chiếu là Multi-category tháng 10/2019. Số liệu lấy từ notebook kèm theo hoặc tính trực tiếp từ số đếm trong notebook. Các ví dụ ghi “giả định” chỉ minh họa công thức.

## Cách đọc

- S là phiên đủ khóa, T là cặp phiên–sản phẩm. V, VC, VCP và VP lần lượt chỉ có xem, có xem rồi thêm giỏ, đi đủ ba bước và có xem rồi mua. Ký hiệu V bao gồm cả phiên tiến xa hơn. Các bước phải tăng nghiêm ngặt về thời gian.
- Mọi tỷ lệ dưới đây tính bằng 100 × tử số / mẫu số, trả NULL nếu mẫu số 0. Chênh lệch giữa hai tỷ lệ dùng điểm phần trăm. Làm tròn khi hiển thị.
- Trường đầu vào chung gồm nguồn, user_id, user_session, event_type, event_time. Sản phẩm cần thêm product_id, danh mục cần category_id. K26 dùng price tại Purchase. Thời gian theo UTC.
- UC01 phễu, UC02 bỏ giỏ, UC03 sản phẩm, UC04 hành trình, UC05 thời gian. K01–K06 dùng cho tổng quan và kiểm tra các UC.

## Tổng quan

| ID | Chỉ số và đơn vị đếm | Công thức và điều kiện | Mốc tháng 10 |
|---|---|---|---:|
| K01 | Tổng sự kiện · dòng | Đếm dòng kể cả thiếu phiên, giữ thao tác lặp | 42.448.764 |
| K02 | Khách hàng · ID | Đếm phân biệt nguồn và user_id có dữ liệu | 3.022.290 |
| K03 | Phiên · S | Đếm S phân biệt, loại 2 dòng thiếu khóa | 9.244.770 |
| K04 | Sản phẩm · ID | Đếm phân biệt nguồn và product_id ở mọi hành động | 166.794 |
| K05 | Thời lượng trung bình · giây/S | Trung bình của max(event_time) − min(event_time) trên S. Phiên một mốc bằng 0 | 1.041,83704 |
| K06 | Sự kiện trung bình · dòng/S | 42.448.762 dòng đủ khóa / K03 | 4,591651 |

## UC01 · Chuyển đổi và rời phễu

| ID | Chỉ số | Đơn vị và công thức | Kết quả |
|---|---|---|---:|
| K07 | Phiên xem | Đếm S có V | 9.243.001 |
| K08 | Phiên thêm sau xem | Đếm S có VC | 569.876 |
| K09 | Phiên đủ ba bước | Đếm S có VCP, có thể dùng lần mua sau | 288.767 |
| K10 | Xem → thêm giỏ | K08 / K07 | 6,16549% |
| K11 | Thêm sau xem → mua | K09 / K08 | 50,67190% |
| K12 | Hoàn thành phễu ba bước | K09 / K07 | 3,12417% |
| K13 | Xem → mua | 627.923 S có VP / K07 | 6,79350% |
| K14 | Phiên có mua | 629.560 S có Purchase / K03 | 6,80990% |
| K15 | Rời sau xem | (K07 − K08) / K07 | 93,83451% |
| K16 | Rời sau thêm giỏ trong phễu | (K08 − K09) / K08 | 49,32810% |

K16 xét phiên đã đi qua View và Cart, còn K19 xét từng sản phẩm đã thêm và cửa sổ theo dõi. Không dùng thay thế cho nhau.

## UC02 · Bỏ giỏ và thứ tự mua

| ID | Chỉ số | Đơn vị và công thức | Kết quả |
|---|---|---|---:|
| K17 | Cặp Cart đủ điều kiện | Số T có Cart, đủ 6 giờ và không mơ hồ theo BR11 | 627.132 |
| K18 | Cặp chưa mua | K17 trừ 303.524 cặp có mua hợp lệ sau Cart đầu trong 6 giờ | 323.608 |
| K19 | Tỷ lệ bỏ giỏ quan sát | K18 / K17 | 51,6013% |
| K20 | Không thấy giỏ trước lần mua đầu | 348.910 S không có Cart sớm hơn Purchase đầu / 629.560 S có mua | 55,42125% |

## UC03 · Sản phẩm

K21–K23 tính riêng từng sản phẩm. Tổng gộp bên dưới dùng cặp T, không cộng phần trăm. Ví dụ sản phẩm 5100166 lấy từ ô 06.

| ID | Chỉ số | Đơn vị và công thức | Kết quả hoặc ví dụ |
|---|---|---|---|
| K21 | Phiên xem sản phẩm | Đếm T có View của sản phẩm | 663 cho 5100166, toàn nguồn 27.783.988 |
| K22 | Phiên mua sau xem sản phẩm | Đếm T có VP cùng sản phẩm | 0 cho 5100166, toàn nguồn 688.130 |
| K23 | Chuyển đổi sản phẩm | K22 / K21 | 0% cho 5100166, gộp 2,47671% |
| K24 | Mức chuẩn danh mục | Tổng K22 / tổng K21 của các sản phẩm khác cùng danh mục, trước ngưỡng lọc | 7.959 / 176.494 ≈ 4,510% |
| K25 | Khoảng hụt chuyển đổi | K24 − K23 theo điểm phần trăm. NULL khi thiếu một thành phần | Khoảng 4,510 điểm cho 5100166 |
| K26 | Giá trị mua quan sát | Tổng price hợp lệ trên dòng Purchase, giữ giá 0. Tách nguồn và đơn vị tiền. Không suy ra doanh thu thuần | Chưa đo. Giả định hai dòng giá 30 và 50 cho tổng 80 |

## UC04–05 · Hành trình và thời gian

| ID | Chỉ số | Đơn vị và công thức | Ví dụ giả định, chưa đo trên file |
|---|---|---|---|
| K27 | Trung vị thời gian mua | P50 số giây từ View đầu tới Purchase đầu với View đầu sớm hơn. Loại phiên thiếu một trong hai mốc | 10, 20, 30 giây cho P50 = 20 giây |
| K28 | Thời gian mua P95 | Phân vị liên tục 95% trên cùng tập K27, nội suy tuyến tính | 10, 20, 30 giây cho P95 = 29 giây |
| K29 | Tỷ lệ chuyển tiếp A → B | Số cặp hành động liền kề A → B / số cặp liền kề bắt đầu bằng A có thứ tự rõ, cắt ở lần mua đầu | 3 trên 10 bằng 30% |
| K30 | Tỷ lệ mua theo giờ bắt đầu | S có mua / toàn bộ S bắt đầu trong cùng nhóm giờ UTC | 7 trên 100 bằng 7% |

K05 đo chiều dài toàn phiên nên không thay thế K27 hoặc K28. Khi nhóm theo giờ, gán phiên theo giờ bắt đầu dù mua sau nửa đêm.
