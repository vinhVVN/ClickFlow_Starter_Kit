# ANA16 · Kiểm tra phiên và công bố KPI

## Đối soát cụm ngày 27/12/2026

[SQL Lab](../../dashboard/ana16_gold_qa.sql) trả về 150 ngày, 8.210.066 cặp xem, 912.440 thêm sau xem và 139.830 mua sau cả hai bước. Con trỏ business v3 khớp sáu view. Truy vấn lịch sử qua Delta với con trỏ v2 trả về 149 ngày và 138.754 cặp mua đúng thứ tự. Bản v3 thêm 1.076 cặp. Đây là so sánh hai phiên bản đã công bố.

- YARN 0051 kiểm tra toàn bộ Silver v5. 4.471.694 dòng và 4.471.694 khóa phiên duy nhất. 20.415.195 sự kiện gắn phiên cộng 4.559 sự kiện thiếu mã bằng tổng Gold.
- Ngày 02/02/2020 UTC có 156.196 sự kiện và 136 sự kiện thiếu mã. 11 nhóm danh mục cùng khớp SQL Lab. Lọc thêm apparel.glove cho phễu 175 → 29 → 7, còn 97 trên 118 cặp có giỏ chưa mua.
- Bộ lọc danh mục không đổi chỉ số tổng quan. Bảng hành trình giữ nguyên khi đổi ngày, biểu đồ giờ cập nhật theo ngày. Bốn KPI và chuỗi ngày giữ đúng giá trị khi tải lại toàn kỳ. Ép truy vấn lại số sự kiện cho 20.419.754. [Minh chứng](../../results/ana16/gold-qa.json).

## Lần kiểm tra local ngày 24/12

Ngày 24/12/2026, TV3 kiểm tra dữ liệu mẫu bằng Spark 3.5.7, Delta 3.3.2 và Java 17 trên WSL2. Kết quả dưới đây phân biệt thử nghiệm trong catalog tạm và việc đọc dữ liệu từ cụm. Không thay con trỏ Gold của nhóm.

## Dữ liệu thật trong môi trường thử riêng

Đầu vào là phần dữ liệu Cosmetics từ ngày 01/02 đến hết ngày 03/02/2020 UTC của Silver v43, cùng mẫu với [ANA15](ANA15.md). Bài thử tạo bảng phiên ngày đầu trong thư mục tạm, để trống danh mục sản phẩm và bảng cặp. Sau đó mở rộng mốc phủ dữ liệu lên ba ngày và gọi chính hàm run_ana12. Cách thử tái hiện tình huống phiên đã có trước khi xây dựng bảng cặp. Khoảng này ngắn hơn kỳ lịch sử trên cụm.

| Kiểm tra | Kỳ vọng | Thực tế |
|---|---|---|
| Phân bổ sự kiện | Tổng bằng số có mã cộng số thiếu mã | 478.644 = 478.458 + 186 |
| Khóa phiên | Một dòng cho mỗi khóa, đủ sự kiện | Từ 36.196 lên 112.249 phiên duy nhất, 0 dòng sai |
| Trạng thái | Đã chốt cộng sát biên bằng tổng | 111.883 + 366 = 112.249 |
| Sản phẩm | Dựng lại từ sự kiện đã đọc | 34.047 sản phẩm, 330.993 cặp, 329.430 cặp đã chốt |
| Phễu | Tổng theo ngày, danh mục và sản phẩm khớp nhau | 191.496 xem → 18.375 thêm sau xem → 2.683 mua sau cả hai bước |
| Giỏ | Đã mua sau khi thêm cộng chưa mua bằng số có giỏ | 11.877 + 105.259 = 117.136 cặp |
| Công bố | Ghi đủ 6 bảng tạm và không tự công bố | Đủ 6 bảng, 0 view lộ dữ liệu trước publish |

[Chi tiết kiểm tra trên mẫu](../../results/ana16/sample-ana12.json). Mã ứng dụng local-1798086261989. Đối soát số sự kiện, số cặp và phễu khớp kết quả EXP03. Ngày bắt đầu và kết thúc mẫu có thể cắt ngang phiên. Chỉ dùng các con số này để kiểm tra kỹ thuật.

## T07 đến T10

| Mã | Điều kiện kiểm tra | Kết quả cục bộ |
|---|---|---|
| T07 | ID giống nhau giữa hai nguồn vẫn tách đúng | PASS, 4 phiên và 5 cặp, tách Cosmetics và Multi-category |
| T08 | Cùng sản phẩm, tăng thời gian nghiêm ngặt | PASS, phễu 4/3/1, loại mua khác sản phẩm, unit test loại timestamp trùng |
| T09 | E11 cập nhật S2, retry không đổi | PASS, 4/3/2, bỏ giỏ từ 2/3 xuống 1/3, 9 bảng khớp full khi bỏ cột theo dõi batch |
| T10 | Giữ bản cũ đến khi đổi con trỏ | PASS trên Delta tạm, 6 view giữ bản cũ trước và sau retry, cùng chuyển sang bản mới khi cập nhật con trỏ thử |

[104 dòng kiểm tra đạt](../../results/ana16/fixture-ana16.txt) gồm các bước kiểm tra lặp lại. T10 mô phỏng ngắt trước publish bằng cách để nguyên con trỏ, không ngắt dịch vụ. Còn kiểm thử cụm cùng TV2 và đối soát SQL Lab, bộ lọc, làm mới trên Superset sau khi công bố.

## Lệnh tái lập

Từ gốc repo, dùng Spark có JAR Delta và PyYAML, đặt SAMPLE theo [hướng dẫn ANA15](ANA15.md). Mỗi lần chạy tạo một catalog trong bộ nhớ và kho Delta tạm riêng.

```bash
python3 -m unittest discover -s tests -v
spark-submit --master 'local[2]' --driver-memory 2g \
  --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.eventLog.enabled=false \
  scripts/verify_ana05_08.py --incremental
spark-submit --master 'local[2]' --driver-memory 2g \
  --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.eventLog.enabled=false \
  --conf spark.sql.shuffle.partitions=4 scripts/verify_ana12_sample.py \
  --sample "${SAMPLE:?}" --start 2020-02-01 --end 2020-02-04
```

## Đối chiếu trên cụm trước khi cập nhật

Kết quả đọc qua Thrift ngày 24/12. Manifest v133 có 470 batch SILVER_READY duy nhất, tổng 19.962.564 dòng. Số này khớp fact_events v43. Mốc source_progress v6 là 01/10/2019 đến trước 25/02/2020 UTC. Phiên v2 có 898.901 dòng đến ngày 01/11/2019. Chỉ ghép phiên v2 với sự kiện v10 và tiến độ v2 như [bàn giao TV4](TV4_SESSION_HANDOFF.md). Con trỏ business còn trống khi kiểm tra.

Khi lịch ghi và ETL10 đã được xác nhận, kiểm tra lại các phiên bản và batch của đợt dự kiến với TV2. Chạy [ANA12](ANA12_13.md), đối soát [phiên](../../scripts/audit_session_handoff.sql), so cùng run_id và tổng phễu trên sáu bảng trước khi TV2 công bố. Sau đó chạy [SQL kiểm tra view](../../dashboard/ana13_smoke.sql) và so cùng bộ lọc trên dashboard. Không dùng timestamp thay cho batch_id.
