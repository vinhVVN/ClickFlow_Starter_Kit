# ANA01.4 · Từ điển dữ liệu sự kiện

**ClickFlow Lakehouse · TV3 — Đặng Minh Tài · 15/12/2026**<br>
Phạm vi gồm một cửa hàng Multi-category trong tháng 10/2019. Một dòng biểu diễn một lần hệ thống ghi nhận hành động của một người dùng trên một sản phẩm. Một lần mua có thể tạo nhiều dòng. File không có mã đơn hàng.

## 1. Nguồn và phạm vi đối soát

| Thuộc tính | Kết quả |
|---|---|
| Nguồn | [Kaggle · eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store?select=2019-Oct.csv) |
| File và dung lượng | `2019-Oct.csv` · 5.668.612.855 byte |
| Bằng chứng | `01_dataset_eda_da_chay.ipynb` · DuckDB 1.3.2 · các mục 01–16 |
| SHA-256 của CSV | `fedd938409b5f836ec89b39c861b13dad99fc7cd9beb1fddd97a2d50488b5b80` |
| Khoảng quan sát UTC | 2019-10-01 00:00:00 đến 2019-10-31 23:59:59 |
| Quy mô | 42.448.764 dòng × 9 cột · 0 dòng ngoài tháng · 0 ô có nội dung sai kiểu thử chuyển |
| Phạm vi tính | Giữ dòng lặp. Có 42.448.762 dòng đủ khóa phiên và 2 dòng thiếu khóa. |

Các kiểu bên dưới là kiểu thử chuyển trong EDA. Notebook đọc cả chín cột dưới dạng `VARCHAR`, coi giá trị rỗng sau khi bỏ khoảng trắng hai đầu là thiếu. Tỷ lệ thiếu dùng mẫu số 42.448.764. Cột không thiếu trong tháng này vẫn cần kiểm tra ở các lô khác.

## 2. Chín trường trong CSV

| Trường | Kiểu thử chuyển | Ý nghĩa và giá trị quan sát | Số ô thiếu | Cách dùng đề xuất |
|---|---|---|---:|---|
| `event_time` | TIMESTAMPTZ | Thời điểm phát sinh hành động, UTC | 0 | Sắp thứ tự, đo thời lượng và phân nhóm theo giờ UTC. Giữ cờ khi trùng mốc. |
| `event_type` | VARCHAR | Hành động trên sản phẩm, gồm ba giá trị ở mục 3 | 0 | Chuẩn hóa chữ thường và khoảng trắng. Báo riêng loại mới khi nạp lô khác. |
| `product_id` | BIGINT | Mã sản phẩm, 166.794 giá trị phân biệt | 0 | Ghép với nguồn khi nối bảng. Giữ cùng sản phẩm khi đo chuyển đổi sản phẩm. |
| `category_id` | BIGINT | Mã danh mục, 624 giá trị phân biệt | 0 | Dùng làm khóa phân nhóm danh mục trong từng nguồn. Tránh chuyển sang số thực gây mất chữ số. |
| `category_code` | VARCHAR | Nhãn phân cấp, 126 giá trị có dữ liệu, ví dụ `computers.notebook` | 13.515.609 (31,83982%) | Giữ NULL gốc và hiển thị “Chưa rõ danh mục” khi thiếu nhãn. Không gộp các ID chỉ vì thiếu nhãn. |
| `brand` | VARCHAR | Thương hiệu, 3.445 giá trị có dữ liệu | 6.113.008 (14,40091%) | Giữ NULL gốc. Hiển thị nhóm “Chưa rõ thương hiệu” kèm số lượng. |
| `price` | DECIMAL(20,4) | Giá tại sự kiện, từ 0 đến 2.574,07 | 0 | Dùng giá tại bước đang phân tích. Giữ và gắn cờ giá 0. Không cộng giá của lượt xem thành doanh thu. |
| `user_id` | BIGINT | Mã người dùng, 3.022.290 giá trị phân biệt | 0 | Đếm mã theo nguồn. Không suy ra số người ngoài đời hay nối khách giữa hai cửa hàng. |
| `user_session` | VARCHAR | Mã phiên do nguồn cấp, 9.244.421 mã có dữ liệu | 2 (≈ 0,00000471%) | Kết hợp người dùng và nguồn. Giữ hai dòng thiếu trong tổng sự kiện, tách khỏi KPI theo phiên. |

Tổng cộng **19.628.619 ô thiếu**. Một dòng có thể thiếu nhiều trường nên không dùng tổng này làm số dòng thiếu. Số ID và số nhãn danh mục khác nhau, cần kiểm tra ánh xạ trước khi điền nhãn từ ID.

## 3. Miền giá trị và phân phối

| Hành động | Nghĩa trong dữ liệu | Số dòng | Tỷ trọng sự kiện |
|---|---|---:|---:|
| `view` | Xem sản phẩm | 40.779.399 | 96,0673% |
| `cart` | Thêm sản phẩm vào giỏ | 926.516 | 2,1827% |
| `purchase` | Ghi nhận mua sản phẩm | 742.849 | 1,7500% |
| **Tổng** | | **42.448.764** | **100%** |

Không quan sát thấy `remove_from_cart` trong file này. Không thể đếm số lần xóa sản phẩm khỏi giỏ từ ba loại hành động trên.

| Đại lượng | Nhỏ nhất | Trung bình | P50 | P95 | P99 | P99,9 | Lớn nhất |
|---|---:|---:|---:|---:|---:|---:|---:|
| Giá trên mỗi dòng sự kiện | 0 | 290,323661 | 162,93 | 1.010,25 | 1.741,34 | 2.552,93 | 2.574,07 |
| Số sự kiện mỗi phiên đủ khóa | 1 | 4,591651 | 2 | 16 | 32 | 69 | 1.159 |

Có 68.673 sự kiện giá 0 và 0 giá âm. Phân phối giá tính theo lượt tương tác, nên sản phẩm xuất hiện nhiều có trọng số cao hơn. CSV không có trường tiền tệ, số lượng, hoàn tiền hoặc chiết khấu.

## 4. Khóa và đơn vị đếm

| Đơn vị | Cách xác định | Kết quả tháng 10 |
|---|---|---:|
| Dòng sự kiện | Đếm từng dòng nguồn | 42.448.764 |
| Phiên | Cặp `(user_id, user_session)` đủ khóa trong file này | 9.244.770 |
| Phiên có mua | Phiên có ít nhất một `purchase` | 629.560 |
| Cặp phiên–sản phẩm có mua | Thêm `product_id` vào khóa phiên, có ít nhất một `purchase` cùng sản phẩm | 690.372 |
| Dòng mua | Mỗi dòng `purchase`, kể cả nhiều lần trong một phiên | 742.849 |

**Khi tích hợp Silver**, thêm `source_id` vào đầu các khóa. TV2 cần cấp `event_id` ổn định qua lần chạy lại, chẳng hạn từ nguồn, định danh file và vị trí dòng ổn định. `source_id`, `event_id`, `ingest_time` và `batch_id` là metadata đề xuất bổ sung, không có trong CSV.

## 5. Các kiểm tra cần giữ khi triển khai

| Bằng chứng EDA | Rủi ro | Xử lý đề xuất cho TV2 và TV3 |
|---|---|---|
| 18.099 nhóm giống nhau ở cả 9 cột, gồm 48.319 dòng và 30.220 dòng dư | Xóa nhầm thao tác lặp hợp lệ | Giữ dữ liệu quan sát. Phân biệt nạp lại cùng dòng bằng định danh nguồn. |
| 348 mã phiên dùng chung bởi nhiều người, ảnh hưởng 697 phiên, tối đa 3 người/mã | Gộp nhầm hành trình | Kiểm tra tính duy nhất của khóa ghép ở bảng phiên. |
| 2 dòng thiếu phiên, không có dòng mua thiếu khóa | Sinh phiên giả khi điền chung một mã | Theo dõi riêng và đối soát tổng dòng trước, sau khi lọc khóa. |
| 29.605 phiên qua ngày UTC | Cắt mất bước mua ở ngày sau | Dựng phiên trước khi phân ngày. Tính lại phiên bị ảnh hưởng khi có dữ liệu mới. |
| 25.711 nhóm trùng thời điểm, gồm 63.907 sự kiện trong 20.365 phiên. Có 5.711 nhóm gồm nhiều loại hành động | Suy diễn sai thứ tự | Dùng khóa phụ để tái lập hiển thị. Đánh dấu các bước chưa xác định thứ tự. |
| 9.078 phiên trên 69 sự kiện, chứa 860.026 dòng, tương ứng 2,026% dòng đủ khóa | Một số khóa có thể tạo tải lớn | Theo dõi khi chạy Spark. Chưa đủ bằng chứng để loại phiên hay kết luận bot. |

Các số liệu này là mốc đối soát cho đúng file và cách đếm nêu trên. Xem [ANA01.5 · Đặc tả bài toán nghiệp vụ](business_use_cases.md) để biết cách sử dụng.
