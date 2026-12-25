# ANA02 · Quy tắc nghiệp vụ và căn cứ lựa chọn

**ClickFlow Lakehouse · TV3 · Đặng Minh Tài**<br>
Phạm vi thực nghiệm là Multi-category tháng 10/2019. Đây là cấu hình TV3 đề xuất để triển khai ANA03. Chưa có phê duyệt chung hoặc kiểm chứng trên cửa hàng khác. [Khóa S và T](grain_definition.md) · [KPI](kpi_dictionary.md) · [Ca kiểm tra](analytics_test_cases.md)

## 1. Dữ liệu và thứ tự

- **BR01** · Giữ định danh theo nguồn. Có 348 mã phiên trùng giữa người dùng, nên luôn ghép người dùng với mã phiên.
- **BR02** · Giữ 2 dòng thiếu mã phiên ở tổng sự kiện, tách khỏi các chỉ số cần S và T. Không thay bằng một mã chung.
- **BR03** · Giữ 30.220 dòng dư trùng nội dung khi tái lập EDA. Chặn nạp lại cùng dòng bằng ID sự kiện ổn định. Không suy ra trùng kỹ thuật chỉ từ chín cột giống nhau.
- **BR04** · Thời gian UTC. Giữ nguyên 29.605 phiên qua ngày. Gán KPI phiên theo ngày bắt đầu, KPI bỏ giỏ theo ngày Cart đầu, lưu lượng theo thời điểm phát sinh. Khi có dữ liệu muộn, tính lại khóa bị ảnh hưởng cùng cả kỳ cũ và mới.
- **BR05** · Giữ category_id khi thiếu category_code (31,84%). Hiển thị nhóm chưa rõ nếu thiếu brand (14,40%). Giữ và gắn cờ 68.673 sự kiện giá 0.
- **BR06** · Tính tỷ lệ từ số đếm chưa làm tròn. Mẫu số 0 trả NULL. Với KPI phân biệt hoặc phân vị, tính lại trên tập gốc đúng cấp khi đổi bộ lọc.

## 2. Xác nhận chuyển đổi

- **BR07** · Dùng thời gian tăng nghiêm ngặt. Với V đầu và P cuối, VC cần có C sau V, VCP cần tồn tại C nằm giữa V và P. VP chỉ cần V trước P. Cho phép lặp và xen kẽ. Mỗi phiên được đếm tối đa một lần mỗi cờ.
- **BR08** · K20 so sánh Cart đầu với Purchase đầu. Một phiên có thể đạt K20 và vẫn đạt VCP ở lần mua sau. 348.910 phiên gồm 337.699 phiên không thấy Cart và 11.211 phiên Cart sau lần mua đầu.
- **BR09** · Khi cùng timestamp, ID phụ chỉ giúp sắp xếp hiển thị. Nếu đổi dấu > thành ≥, VC tăng tối đa 1.184 phiên, VCP tăng 740, VP tăng 0. Có 1.194 phiên thay đổi ít nhất một cờ, do các tập có giao nhau.
- **BR10** · Đo chuyển đổi sản phẩm trên cùng T. Với hành trình đến lần mua đầu, giữ thao tác lặp, cắt tại lần mua đầu, loại chuyển tiếp chưa rõ thứ tự và không nối tắt qua nhóm mơ hồ.

## 3. Chọn cửa sổ bỏ giỏ

**BR11 · Đề xuất H = 6 giờ** cho cùng phiên và sản phẩm. Lấy Cart đầu c. Một Purchase hợp lệ nếu c < p ≤ c + H. Mốc cuối dữ liệu là 01/11/2019 00:00 UTC, loại trừ. Chỉ nhận c + H nhỏ hơn mốc đó. Nếu chỉ có mua đồng thời với c và không có mua sau hợp lệ, tách khỏi mẫu số. Một lần mua trước Cart không làm cặp đủ điều kiện chuyển đổi.

| H | Đủ quan sát và rõ thứ tự | Chưa đủ thời gian | Chưa mua | Tỷ lệ (%) | Tỷ lệ trên cùng 605.202 cặp (%) |
|---|---:|---:|---:|---:|---:|
| 15 phút | 628.195 | 12 | 327.888 | 52,1953 | 52,4284 |
| 30 phút | 628.180 | 27 | 325.366 | 51,7950 | 52,0322 |
| 1 giờ | 628.155 | 52 | 324.531 | 51,6642 | 51,9010 |
| **6 giờ** | **627.132** | **1.075** | **323.608** | **51,6013** | **51,8367** |
| 12 giờ | 623.489 | 4.718 | 321.831 | 51,6178 | 51,8362 |
| 24 giờ | 616.729 | 11.478 | 318.903 | 51,7088 | 51,8361 |
| 48 giờ | 605.202 | 23.005 | 313.711 | 51,8358 | 51,8358 |

**BR12** · So sánh độ trễ trên tập chung đủ 48 giờ, loại các cặp trùng thời điểm Cart và mua. Từ 1 lên 6 giờ ghi nhận thêm 389 cặp mua. Từ 6 lên 48 giờ chỉ thêm 6 cặp, tương đương khoảng 0,001 điểm phần trăm. Chọn 6 giờ giữ thêm 21.930 cặp đủ quan sát so với 48 giờ. Dashboard dùng 51,6013% cho H = 6 giờ. 51,8367% chỉ dùng phân tích độ nhạy. Chỉ số không theo dõi giao dịch ở phiên mới hoặc thao tác xóa giỏ.

## 4. Xếp hạng sản phẩm

**BR13 · Đề xuất ít nhất 100 phiên xem mỗi sản phẩm trong kỳ tháng.** Tính tỷ lệ mua sau xem trên T. Mức chuẩn là tổng số cặp chuyển đổi chia tổng số cặp có View của các sản phẩm khác cùng danh mục trước khi lọc ngưỡng. Không xếp hạng khi thiếu nhóm so sánh, sản phẩm có nhiều ID danh mục khi xem hoặc khoảng hụt không dương.

| Ngưỡng | Sản phẩm đủ lượt | Bao phủ cặp xem (%) | Dưới mức chuẩn | Jaccard Top 20 so với ngưỡng liền trước (%) |
|---|---:|---:|---:|---:|
| 10 | 108.203 | 99,181 | 84.544 | — |
| 50 | 50.083 | 94,165 | 33.884 | 53,846 |
| **100** | **31.522** | **89,475** | **20.126** | **73,913** |
| 500 | 8.336 | 71,438 | 4.684 | 33,333 |
| 1.000 | 4.179 | 60,997 | 2.185 | 48,148 |

**BR14** · Xếp theo mức chuẩn trừ tỷ lệ sản phẩm giảm dần, tiếp đến lượt xem giảm dần rồi mã sản phẩm tăng dần. Jaccard bằng kích thước giao chia kích thước hợp. Ngưỡng 100 giữ 17/20 mã từ ngưỡng 50. Tăng lên 500 chỉ còn 10/20 mã chung và mất 18,037 điểm phần trăm độ bao phủ. Kết quả đo độ nhạy theo ngưỡng, chưa chứng minh ổn định theo tháng hoặc ý nghĩa thống kê. Rà soát quy mô nhóm đối chiếu trước khi ra quyết định.

## 5. Phiên nhiều sự kiện

**BR15** · Giữ toàn bộ phiên đủ khóa cho báo cáo chính. Đánh dấu n > 69 để kiểm tra tải xử lý. P99 và P99,9 đo số hành động, không phải thời gian.

| Tập phiên | Số phiên bị loại | Có mua (%) | VCP/V (%) | VP/V (%) | Thời lượng trung bình (giây) |
|---|---:|---:|---:|---:|---:|
| Toàn bộ | 0 | 6,80990 | 3,12417 | 6,79350 | 1.041,837 |
| n ≤ 32 | 89.626 | 6,75018 | 3,09862 | 6,73362 | 1.006,797 |
| n ≤ 69 | 9.078 | 6,80242 | 3,12177 | 6,78600 | 1.035,044 |

Loại nhóm trên P99,9 làm tỷ lệ phiên có mua giảm 0,00748 điểm phần trăm và loại 1.309 phiên có mua. Chưa có căn cứ xem nhóm này là bot. Thời lượng là chênh lệch hai mốc, có thể bao gồm thời gian không hoạt động.
