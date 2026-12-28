# ANA01.5 · Đặc tả năm bài toán phân tích hành vi khách hàng

**ClickFlow Lakehouse · TV3 — Đặng Minh Tài · 15/12/2026**<br>
Nguồn bằng chứng là `01_dataset_eda_da_chay.ipynb`, mục 01–16, chạy trên toàn bộ `2019-Oct.csv` của Multi-category Store. [Từ điển dữ liệu ANA01.4](data_dictionary.md) mô tả chín cột và quy tắc đếm.

## Kết quả định hướng thiết kế

**348.910 trong 629.560 phiên có mua (55,42%) không ghi nhận Cart trước lần mua đầu tiên.** Vì vậy, trang chuyển đổi cần cho người xem thấy cả hành trình qua giỏ và hành trình từ xem đến mua có thể không qua giỏ. Thiếu dấu vết Cart trong phạm vi quan sát chưa chứng minh khách dùng tính năng mua ngay.

| Quan hệ giữa Cart đầu và Purchase đầu | Phiên có mua | Cặp phiên–sản phẩm có mua |
|---|---:|---:|
| Không thấy Cart trong đơn vị quan sát | 337.699 (53,640%) | 385.432 (55,830%) |
| Cart trước lần mua đầu | 280.650 (44,579%) | 300.300 (43,498%) |
| Cart sau lần mua đầu | 11.211 (1,781%) | 4.640 (0,672%) |
| **Tổng** | **629.560** | **690.372** |

Trong 9.244.770 phiên đủ khóa, 629.560 phiên có mua, tương đương **6,81%**. Mẫu số bao gồm cả phiên không ghi nhận View. EDA chưa đo số phiên đi đủ ba bước hoặc tỷ lệ bỏ giỏ. Ví dụ, một phiên mua trước rồi mới xem, thêm giỏ và mua lại có thể hoàn tất phễu ở lần mua sau.

## Quy ước chung đề xuất cho ANA02–03

- Đọc `silver.fact_events`. Khóa phiên gồm `source_id`, `user_id`, `user_session`. Khi phân tích sản phẩm, thêm `product_id`. Tách hai dòng thiếu khóa khỏi phân tích theo phiên.
- So sánh thời gian theo UTC. Chỉ xác nhận bước sau khi thời điểm lớn hơn bước trước. Nếu chỉ có các bước trùng thời điểm, ghi nhận tình trạng chưa rõ thứ tự. Không dùng thứ tự ID làm bằng chứng về hành vi.
- Giữ phiên qua ngày. Đề xuất gán phễu theo ngày bắt đầu phiên, bỏ giỏ theo ngày thêm giỏ, lượt tương tác theo giờ phát sinh. Công bố rõ cách gán ngày trên từng biểu đồ.
- Hiển thị cả tử số và mẫu số. Mẫu số 0 trả về NULL. Khi đổi bộ lọc, tính lại tỷ lệ từ số đếm đúng cấp, tránh lấy trung bình các tỷ lệ ngày.
- Tên bảng Gold, cách gán ngày và ngưỡng dưới đây là đề xuất thiết kế. Các bộ phận liên quan cần thống nhất trước khi triển khai.

## UC01 · Khách rời phễu ở bước nào?

**Vấn đề.** Nếu chỉ theo dõi phiên qua giỏ, quản lý có thể bỏ qua những hành trình mua khác. Đồng thời, bước mất nhiều phiên nhất có thể khác bước có tỷ lệ rời cao nhất.

**Câu hỏi.** Có bao nhiêu phiên đi từ xem đến giỏ, từ giỏ đến mua và từ xem đến mua? Bước nào mất nhiều phiên nhất theo ngày và nguồn?

**Đầu vào.** Khóa phiên, `event_time`, `event_type`. Dùng thêm `product_id` và `category_id` khi phân tích theo sản phẩm hoặc danh mục.

**Cách tính.** Trong mỗi phiên, tìm View đầu, Cart sớm nhất sau View rồi Purchase sớm nhất sau Cart hợp lệ. Độc lập với chuỗi này, tìm Purchase sớm nhất sau View. Cho phép hành động xen giữa và chỉ đếm một lần cho mỗi bước.

| Ký hiệu | Điều kiện |
|---|---|
| V | Có View |
| VC | Có View → Cart |
| VCP | Có View → Cart → Purchase |
| VP | Có View → Purchase, có thể qua giỏ |

Tỷ lệ từng bước là VC/V và VCP/VC. Tỷ lệ hoàn tất qua giỏ là VCP/V. Tỷ lệ mua sau xem là VP/V. Số phiên rời từng bước là V−VC và VC−VCP. Hai phễu có phần giao, không cộng tổng hai phễu. Khi lọc theo danh mục, tìm chuỗi trên cùng sản phẩm trước rồi đếm phiên phân biệt trong từng danh mục.

**Đầu ra.** `gold.funnel_daily` và `gold.funnel_by_category` cung cấp hai phễu, số lượng rời và tỷ lệ rời theo bước. Hiển thị riêng số phiên có mua bất kể View.

**Giá trị.** Quản lý chọn bước cần điều tra dựa trên cả quy mô mất phiên và tỷ lệ rời. Không suy ra nguyên nhân thanh toán hay phí vận chuyển từ dữ liệu này.

**Kiểm tra.** Phải có VCP ≤ VC ≤ V và VCP ≤ VP ≤ V. Chuỗi View → Purchase chỉ đạt VP và V. Chuỗi View → Cart → Purchase đạt cả bốn.

## UC02 · Những sản phẩm nào được thêm giỏ nhưng chưa ghi nhận mua?

**Vấn đề.** 926.516 dòng Cart có thể bao gồm nhiều lần thêm cùng sản phẩm. Lấy số lượt Cart trừ số lượt Purchase sẽ ghép sai sản phẩm và phiên.

**Câu hỏi.** Trong các cặp phiên–sản phẩm có Cart đủ thời gian theo dõi, bao nhiêu cặp chưa ghi nhận mua sau Cart? Tỷ lệ này thay đổi thế nào theo thương hiệu, danh mục và khoảng giá?

**Đầu vào.** Khóa phiên–sản phẩm, thời gian, hành động, danh mục, thương hiệu, giá tại Cart đầu và mốc dữ liệu đã xác nhận đầy đủ.

**Cách tính.** Lấy lần thêm giỏ đầu của mỗi cặp. Đề xuất cửa sổ H giờ kể từ lần thêm đó, chỉ xét cùng phiên và sản phẩm. Tách các cặp chưa quan sát đủ H hoặc chưa rõ thứ tự mua khỏi mẫu số, báo riêng số lượng. Trong tập đủ điều kiện, đánh dấu đã mua nếu có Purchase sau Cart và trong H giờ. Còn lại là chưa ghi nhận mua. Tỷ lệ bỏ giỏ quan sát được bằng số cặp chưa mua chia tổng cặp đủ điều kiện. Một lần mua trước Cart không thay thế lần mua sau Cart.

**Đầu ra.** `gold.cart_abandonment` lưu một dòng mỗi cặp có Cart, mốc thêm giỏ, mốc mua sau giỏ, tình trạng quan sát và kết quả. Dashboard hiển thị quy mô, tỷ lệ và số cặp bị loại khỏi mẫu số.

**Giá trị.** Nhóm kinh doanh ưu tiên nhóm hàng có nhiều cặp chưa mua và tỷ lệ cao. File không ghi nhận xóa giỏ, nên không thể kết luận khách chủ động xóa sản phẩm.

**Kiểm tra.** Thêm A hai lần rồi mua B chỉ tạo một cặp có Cart cho A. Nếu đã đủ H và không mua A thì A thuộc nhóm chưa mua. Cart sát cuối tháng chưa đủ H phải nằm trong nhóm chờ.

## UC03 · Sản phẩm nào nhiều lượt quan tâm nhưng ít chuyển đổi?

**Vấn đề.** Trong 166.794 sản phẩm, xếp hạng chỉ theo tỷ lệ dễ đẩy sản phẩm có rất ít lượt xem lên đầu danh sách cần kiểm tra.

**Câu hỏi.** Sản phẩm nào có lượng phiên xem đủ lớn nhưng tỷ lệ mua sau xem thấp hơn các sản phẩm khác trong cùng danh mục và kỳ?

**Đầu vào.** Khóa phiên–sản phẩm, thời gian, hành động, `category_id`, `category_code`, `brand` và giá tại View đầu.

**Cách tính.** Đếm mỗi cặp có View một lần. Tử số là số cặp có Purchase cùng sản phẩm sau View. Chia tử số cho số cặp có View của sản phẩm. Dùng tổng tử số chia tổng mẫu số của các sản phẩm còn lại trong cùng danh mục làm mức so sánh. Chỉ xếp hạng khi đủ ngưỡng phiên xem và có nhóm đối chiếu. Dùng ID danh mục vì thiếu 31,84% nhãn danh mục. Báo riêng nhóm thiếu thương hiệu.

**Đầu ra.** `gold.product_performance` theo nguồn, sản phẩm và kỳ. Biểu đồ phân tán thể hiện số phiên xem, tỷ lệ mua sau xem và khoảng cách theo điểm phần trăm so với danh mục.

**Giá trị.** Người phụ trách danh mục có danh sách sản phẩm cần kiểm tra về nội dung, giá hoặc trải nghiệm. Dữ liệu hiện tại chưa xác định được nguyên nhân.

**Kiểm tra.** Xem A rồi mua B không tạo chuyển đổi cho A. Sản phẩm không có lượt xem trả về NULL. Danh mục chỉ có một sản phẩm không có mức so sánh nội bộ.

## UC04 · Hành trình nào thường dẫn đến lần mua đầu?

**Vấn đề.** Tổng số lượt theo loại hành động không cho biết thứ tự. Có 20.365 phiên trùng thời điểm và 5.711 nhóm cùng thời điểm có nhiều loại hành động.

**Câu hỏi.** Chuỗi nào phổ biến trước lần mua đầu? Khách thực hiện bao nhiêu hành động và mất bao lâu từ View đầu đến lần mua đầu? Hành vi nào thường theo sau View hoặc Cart?

**Đầu vào.** Khóa phiên, thời gian, hành động, sản phẩm và định danh sự kiện ổn định do ETL cấp.

**Cách tính.** Giữ hành động lặp. Cắt chuỗi tại lần mua đầu hoặc cuối phiên nếu chưa mua. Gắn cờ các nhóm khác loại cùng mốc, tách khỏi thống kê cần thứ tự chắc chắn. Đếm số hành động trước lần mua đầu. Chỉ tính thời lượng khi có View trước lần mua đầu. Tính P50 và P95 trên tập đủ điều kiện. Tỷ lệ chuyển tiếp A → B bằng số cặp liền kề A → B chia số cặp liền kề bắt đầu bằng A có thứ tự xác định.

**Đầu ra.** `gold.customer_journey` lưu chuỗi, cờ mua, cờ mơ hồ, số bước và thời lượng mỗi phiên. Dashboard hiển thị chuỗi phổ biến, tỷ lệ chuyển tiếp và phân phối thời gian. Nếu so sánh khả năng mua theo chuỗi mở đầu, dùng cùng độ dài tiền tố trước mua và bao gồm cả phiên chưa mua.

**Giá trị.** Nhóm sản phẩm nhận diện các bước lặp nhiều và hành trình cần khảo sát thêm. Không coi mọi chuỗi nhiều View là dấu hiệu khó sử dụng.

**Kiểm tra.** Với View → View → Cart → Purchase → Purchase, số hành động trước lần mua đầu là 3. Không tính lần mua thứ hai vào chuỗi. Khi Cart và Purchase cùng giây, không tự khẳng định Cart xảy ra trước.

## UC05 · Giờ đông khách có trùng giờ chuyển đổi cao?

**Vấn đề.** Giờ có nhiều sự kiện mua có thể chỉ là giờ có nhiều lượt truy cập. Phiên qua ngày cũng có thể làm lệch kết quả nếu ghép tử số và mẫu số khác nhóm.

**Câu hỏi.** Giờ và thứ nào có nhiều lượt xem, giỏ và mua? Trong các phiên bắt đầu cùng khung giờ, tỷ lệ có mua khác nhau thế nào?

**Đầu vào.** Thời gian UTC, loại sự kiện, nguồn, khóa phiên, thời điểm bắt đầu phiên và cờ có mua toàn phiên.

**Cách tính.** Đếm sự kiện theo giờ phát sinh. Tách riêng nhóm phiên theo giờ bắt đầu và đếm mỗi phiên một lần. Tỷ lệ phiên có mua bằng số phiên có mua trong nhóm chia số phiên bắt đầu trong nhóm. Khi so sánh các thứ, hiển thị số ngày quan sát và lượt trung bình mỗi ngày. Đánh dấu kỳ biên có thể thiếu lịch sử hoặc thiếu phần cuối phiên.

**Đầu ra.** `gold.hourly_behavior` theo nguồn, ngày và giờ UTC, gồm số sự kiện từng loại, số phiên bắt đầu, số phiên có mua theo giờ bắt đầu và tỷ lệ tương ứng. Biểu đồ nhiệt thứ × giờ tách lưu lượng khỏi tỷ lệ.

**Giá trị.** Nhóm vận hành phân bổ nguồn lực theo tải và chọn khung giờ để thử nghiệm. Kết quả một tháng chưa đủ để suy rộng theo mùa.

**Kiểm tra.** Phiên bắt đầu lúc 23:55 và mua lúc 00:05 hôm sau đóng góp một phiên có mua cho nhóm 23 giờ và một sự kiện mua cho nhóm 0 giờ. Toàn kỳ, trước khi lọc kỳ biên, tổng phiên bắt đầu phải bằng 9.244.770 và tổng dòng mua bằng 742.849.

## Các quyết định chuyển sang ANA02 và ANA03

| Nội dung cần chốt | Đề xuất kiểm chứng | Phối hợp |
|---|---|---|
| Cửa sổ H của UC02 | So sánh tỷ lệ và số cặp đủ quan sát ở nhiều cửa sổ trước khi chọn. Ghi H trên Dashboard. | TV3, TV2 |
| Ngưỡng xếp hạng UC03 | Kiểm tra phân phối số phiên xem theo sản phẩm và độ ổn định của danh sách khi đổi ngưỡng. | TV3 |
| Thời gian và định danh | Xác nhận khóa sự kiện, mốc dữ liệu đầy đủ, cách cập nhật phiên qua ngày và quy tắc xử lý trùng thời gian. | TV2, TV3 |
| Đầu ra dùng chung | Thống nhất khóa phiên với TV4. Giữ cờ mua toàn phiên và thời lượng cuối phiên ngoài đặc trưng dự đoán sớm. | TV3, TV4 |

**Phạm vi nghiệm thu ANA01.5.** Năm bài toán đã có câu hỏi, bằng chứng, đầu vào, cách tính, đầu ra dự kiến, giá trị và ca kiểm tra. Việc tính KPI đầy đủ, triển khai bảng Gold và xác nhận số liệu Dashboard thuộc các công đoạn sau.
