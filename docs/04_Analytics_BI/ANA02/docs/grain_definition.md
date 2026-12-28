# ANA02 · Đơn vị phân tích và khóa dữ liệu

**ClickFlow Lakehouse · TV3 · Đặng Minh Tài**<br>
Bằng chứng từ [notebook chạy nối tiếp ANA01–02](../notebooks/02_kpi_validation_da_chay.ipynb). Phần ANA02 nằm sau bảng tổng kết 16 mục EDA. Cả 12 chỉ số đối soát ở ô 01 đều khớp.

## Định danh dữ liệu đầu vào

- CSV giải nén trên Kaggle, `2019-Oct.csv`, 5.668.612.855 byte, nguồn Multi-category Store.
- SHA-256 ghi nhận tại bước đọc CSV của ANA01, dùng lại trong ANA02<br>
  `fedd938409b5f836ec89b39c861b13dad99fc7cd9beb1fddd97a2d50488b5b80`
- ANA01 đọc toàn bộ byte của CSV theo khối 8 MiB. ANA02 so sánh biến `source_hash` với mã kỳ vọng rồi in lại. Đây là một lần băm nguồn. Các mã của Parquet, file ZIP hoặc notebook có phạm vi khác.
- Muốn xác minh độc lập trong Kaggle, chạy `!sha256sum "/kaggle/input/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store/2019-Oct.csv"` rồi so sánh đủ 64 ký tự.

## Một dòng đại diện cho gì?

Trong file một nguồn, S là cặp (user_id, user_session). Khi ghép nhiều cửa hàng, S gồm (source_id, user_id, user_session). T là cặp (S, product_id). Kỳ báo cáo dùng UTC.

| Đơn vị | Khóa logic trong Lakehouse | Số liệu tháng 10/2019 | Nguyên tắc tổng hợp |
|---|---|---:|---|
| Sự kiện | source_id, event_id | 42.448.764 | Đếm dòng nguồn. ETL bổ sung ID ổn định qua retry. |
| Người dùng | source_id, user_id | 3.022.290 | Đếm phân biệt lại khi đổi kỳ. |
| Phiên | S | 9.244.770 | Mỗi phiên đóng góp tối đa một lần cho mỗi bước. |
| Sản phẩm | source_id, product_id | 166.794 | Đếm ID phân biệt trong kỳ. |
| Phiên–sản phẩm | T | 27.783.988 cặp có View | Đếm cặp riêng theo điều kiện. Có 628.207 cặp có Cart. |
| Danh mục | source_id, category_id | 624 | Giữ ID kể cả khi thiếu nhãn. |
| Ngày | source_id, ngày UTC | 01–31/10 | Cộng các số đếm trên nhóm không giao nhau, sau đó tính tỷ lệ. |
| Giờ | source_id, ngày UTC, giờ | 0–23 | Tách giờ phát sinh sự kiện với giờ bắt đầu phiên. |

## Đối soát và giao diện dữ liệu

- 42.448.762 dòng có khóa phiên cộng 2 dòng thiếu khóa bằng tổng sự kiện. Hai dòng thiếu khóa đều không phải Purchase.
- 742.849 dòng Purchase thuộc 690.372 cặp T và 629.560 phiên S có mua. CSV không chứa mã đơn hàng.
- 9.243.001 phiên có View, ít hơn tổng phiên 1.769. Vì vậy K12, K13 dùng mẫu số khác K14.
- Ví dụ một phiên xem A, thêm B rồi mua C đạt phễu cấp phiên. Cả ba sản phẩm đều không đạt chuỗi ba bước cùng sản phẩm.
- Khi lọc theo danh mục, tìm chuỗi hợp lệ trên T rồi đếm S phân biệt trong từng danh mục. Một S có thể thuộc nhiều danh mục. Không cộng các dòng danh mục thành tổng phiên toàn cửa hàng.
- Với ANA03, TV2 cần cung cấp mã nguồn, ID sự kiện ổn định, thời điểm UTC, khóa người dùng và phiên, sản phẩm, danh mục, loại hành động, giá, thương hiệu, batch và mốc dữ liệu hoàn chỉnh. TV3 và TV4 dùng chung S. Khi dự đoán sớm, chỉ dùng đặc trưng có trước hoặc tại mốc dự đoán.
