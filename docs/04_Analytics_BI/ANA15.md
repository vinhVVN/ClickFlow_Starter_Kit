# ANA15 · Truy vấn CSV, Parquet và Delta

## Đối chiếu trên YARN ngày 25/12/2026

Ứng dụng `application_1797995394702_0028` dùng 3 executor, 1 lõi mỗi executor, 24 shuffle partition. Cùng mẫu Silver v43, 3 truy vấn trên 3 định dạng, lặp 3 lượt sau khi làm nóng. Trong [27 phép đo](../../results/ana15/exp03-yarn.json), cả 9 tổ hợp có số byte đọc và trung vị tính lại khớp nhật ký. Đã lược địa chỉ mạng của executor.

| Truy vấn | CSV | Parquet | Delta |
|---|---:|---:|---:|
| Đếm theo loại sự kiện | 853 ms | 642 ms | 1.753 ms |
| Phễu chuyển đổi | 911 ms | 642 ms | 1.892 ms |
| Lọc một ngày | 949 ms | 828 ms | 1.900 ms |

Parquet nhanh nhất trên mẫu 3 ngày trong lần đo này. Với bảng dùng chung, Delta còn có vai trò cập nhật theo khóa và đối chiếu phiên bản công bố. Không ngoại suy độ trễ của mẫu cho toàn bộ lịch sử.

## Kết quả thử ngày 24/12/2026

Mẫu Cosmetics gồm 478.644 sự kiện từ 01/02 đến hết 03/02/2020 UTC và 330.993 cặp phiên–sản phẩm. Đã đọc danh sách tệp đang hoạt động từ log Delta của `silver.fact_events` phiên bản 43. Có 24 tệp giao với khoảng thử, gồm cả một phần ngày 04/02 đã loại trước khi đo. Chỉ dùng CSV trong thư mục thử nghiệm để so sánh định dạng. Mọi kết quả trong bảng là **Spark local[2] trên WSL2**. [Kết quả từng lượt](../../results/ana15/exp03-local.json) có mã ứng dụng, job, stage và số byte.

| Truy vấn | CSV | Parquet | Delta |
|---|---:|---:|---:|
| Đếm theo nguồn và loại sự kiện | 464 ms | 165 ms | 401 ms |
| Phễu theo cặp đã chốt | 617 ms | 182 ms | 282 ms |
| Đếm theo loại trong ngày 02/02 | 542 ms | 207 ms | 258 ms |

Mỗi ô là trung vị 3 lượt sau một lượt làm nóng cho từng tổ hợp. Cả 27 kết quả khớp bản tham chiếu tính trên DataFrame trước khi ghi. Phễu dùng khóa, các bước tăng thời gian nghiêm ngặt và biên 30 phút theo ANA05–06 trong khoảng thử. Có 191.496 cặp xem, 18.375 cặp thêm sau xem và 2.683 cặp mua sau cả hai bước. Đây là số kiểm tra mẫu. Một phiên có thể vượt qua biên cắt mẫu nên không dùng để công bố KPI toàn kỳ.

| Dữ liệu đo | CSV | Parquet | Delta |
|---|---:|---:|---:|
| Dung lượng bảng sự kiện, byte | 74.852.861 | 13.887.961 | 13.897.174 |
| Dung lượng bảng cặp, byte | 44.936.944 | 10.518.158 | 10.527.537 |
| Input bytes trung vị khi đếm sự kiện | 75.437.705 | 583.182 | 585.199 |
| Input bytes trung vị khi tính phễu | 45.288.068 | 2.073.004 | 2.074.409 |
| Input bytes trung vị khi lọc ngày | 75.437.705 | 890.544 | 892.053 |

Parquet có thời gian ngắn nhất trên cả ba truy vấn của mẫu. Khi đếm theo loại, Spark chỉ cần source_id và event_type. Định dạng cột cho phép đọc phần dữ liệu cần dùng, còn CSV vẫn phải đi qua các dòng văn bản. Parquet và Delta có số byte đọc gần nhau. Chênh lệch thời gian còn chịu ảnh hưởng của xử lý metadata, lập kế hoạch và chi phí khởi tạo trên mẫu nhỏ. Giữ Delta trong pipeline để có phiên bản và MERGE. Đo lại trên HDFS trước khi chọn tối ưu cho cụm.

## Phương pháp

- Spark 3.5.7, Delta 3.3.2, Java 17, WSL2 trên i5-12500H, RAM WSL khoảng 7,6 GiB, driver 2 GiB và shuffle 4. Một máy nên không đo chi phí mạng liên worker.
- Cùng schema và phép chiếu, 4 phân vùng theo khóa phiên, cùng thứ tự sắp xếp. CSV văn bản, Parquet và Delta dùng Snappy. So sánh này bao gồm ảnh hưởng của nén. Dung lượng thư mục tính cả metadata Delta.
- Giải phóng DataFrame đã lưu đệm trước khi đọc lại. Không xóa cache hệ điều hành. Đổi thứ tự định dạng từng vòng. Đo từ lúc tạo truy vấn SQL đến khi lấy kết quả tổng hợp, không tính dựng phiên, ghi tệp và đọc thống kê.
- Đối chiếu schema, số dòng và từng kết quả với cùng dữ liệu đầu vào. Ghi 9 kế hoạch EXPLAIN FORMATTED và thống kê Spark theo job group. Input bytes do Spark báo có thể gồm đọc lặp và metadata. Không có spill ra đĩa trong 27 lượt.

## Chạy lại

Dùng Spark có JAR Delta tương thích và PyYAML. Từ gốc repo, biến SAMPLE trỏ tới thư mục riêng chứa đủ tệp Silver Parquet đang hoạt động tại phiên bản đã chọn cho cửa sổ này. Không trỏ vào cả thư mục của một bảng Delta vì có thể chứa tệp đã loại.

```bash
spark-submit --master 'local[2]' --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=4 --conf spark.hadoop.fs.defaultFS=file:/// \
  scripts/benchmark_ana15.py --sample "${SAMPLE:?}" --version 43 \
  --start 2020-02-01 --end 2020-02-04 --day 2020-02-02 --output runtime/ana15
```

Trên cụm, dành riêng lịch EXP03 với TV1 sau khi đủ điều kiện WBS. Chọn phiên bản đã kiểm tra và khoảng ngày có dữ liệu, xác nhận dung lượng HDFS trước khi chạy. Lệnh dưới minh họa cùng mẫu, dùng tài nguyên của main f819658, từ client có cấu hình Hadoop, Spark và Delta của nhóm. Điền DRIVER_HOST bằng địa chỉ driver mà executor truy cập được. Bỏ --sample để đọc thẳng Delta qua HDFS. Mỗi lần tạo thư mục riêng dưới sandbox/tv3/exp03. Không có lệnh tự xóa hoặc ghi bảng chung.

```bash
spark-submit --master yarn --deploy-mode client --driver-memory 1536m \
  --num-executors 3 --executor-cores 1 --executor-memory 1024m \
  --conf spark.executor.memoryOverhead=384m --conf spark.dynamicAllocation.enabled=false \
  --conf spark.driver.host="${DRIVER_HOST:?}" --conf spark.driver.bindAddress="$DRIVER_HOST" \
  --conf spark.pyspark.python=/opt/bigdata/venv/bin/python \
  --conf spark.yarn.archive=hdfs://cf-master:9000/spark-jars/spark-libs.zip \
  --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=hdfs://cf-master:9000/spark-logs \
  scripts/benchmark_ana15.py --version 43 --start 2020-02-01 --end 2020-02-04 \
  --day 2020-02-02 --output runtime/ana15
```

Đối chiếu app ID, executor thực tế, mạng và cấu hình, 27 dòng có số byte đọc, kết quả, median và 9 plan với Spark History. Khi job lỗi, không dùng lượt thiếu làm kết quả nghiệm thu.
