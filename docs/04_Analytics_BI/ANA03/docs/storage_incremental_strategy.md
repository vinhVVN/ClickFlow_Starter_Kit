# Ghi dữ liệu và điều kiện công bố

## Phạm vi

Nguồn là Delta external tại địa chỉ theo config. Không đổi partition, location, owner hoặc DDL. Dùng một writer cho mỗi bảng. ANA04 chỉ đọc bảng Silver, tạo DataFrame và trả số liệu kiểm tra, chưa MERGE hay cập nhật con trỏ. Các bước sau là thiết kế cho ANA05, ANA06 và ANA12.

## Thứ tự cập nhật

1. TV2 xác nhận lô SILVER_READY và source_progress. Lấy session_key hợp lệ trong lô. Đọc lại mọi sự kiện cùng khóa, không giới hạn vào ngày lô mới. Lặp lại lô không thêm bản sao.
2. Khi coverage tiến, kiểm tra thêm phiên có cờ hoàn tất thay đổi dù không có sự kiện mới. Nếu lô sửa hoặc xóa khóa, cần tập trước và sau. Không xác định được thì đối chiếu bằng dựng lại đầy đủ.
3. Tính lại phiên, các cặp sản phẩm và dimension. MERGE theo khóa trong tables.json, thay số đo thay vì cộng. Xử lý khóa không còn trong tập bị ảnh hưởng. So hai chiều bằng exceptAll với bản dựng lại, tách metadata cập nhật nếu khác lô.
4. Tính đầy đủ sáu snapshot nghiệp vụ cho mọi nguồn với run_id = batch_id. Không giới hạn vào nguồn của lô mới. Khi retry chỉ thay snapshot tương ứng chưa công bố, không ghi chồng run đang phục vụ.
5. Kiểm tra khóa duy nhất, các cặp có phiên và sản phẩm, N3 ≤ N2 ≤ N1, phạm vi tỷ lệ, giỏ và dữ liệu từng nguồn. TV2 đổi gold.publish_state cho stream_name = business sau khi đủ sáu commit thành công. BI đọc gold.v_* qua Thrift.
6. Lỗi giữa chừng giữ run cũ. Phục hồi bằng snapshot đã duyệt và cập nhật con trỏ có kiểm soát. Không xóa dữ liệu run đang hoạt động. Delta commit riêng từng bảng, vì vậy không dựa vào latest của từng bảng.

## Điều kiện nghiệm thu về sau

T07 cách ly namespace, T08 thứ tự và sai sản phẩm, T09 phiên có dữ liệu muộn và tính lại, T10 lỗi trước publish. Bản ANA04 kiểm tra dựng phiên và dùng hàm tham chiếu cho phễu. Kiểm thử MERGE nhiều bảng, DAG, Thrift, Superset, YARN và số liệu thật thuộc giai đoạn tích hợp.
