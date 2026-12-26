# ML11: giảm áp lực heap, giữ nguyên tài nguyên

Phạm vi TV4, T=5 và 14 feature EPP theo contract hiện hành. Không thay config,
ETL, sessionization, schema Gold, thuật toán ML hoặc tạo bảng Delta trung gian.

## Cách thực thi

- Raw events đọc từ Silver, không thêm cache raw.
- Session split dùng `MEMORY_AND_DISK`; mapping, popularity, outcomes,
  candidates, prefix, f14, kết quả labels và Gold chuẩn bị ghi dùng `DISK_ONLY`.
  Chưa đo kích thước f14 nên chưa giả định bảng này đủ nhỏ để giữ trong heap.
- Materialize popularity, outcomes và prefix trước khi nhả mapping; materialize
  f14 trước khi nhả prefix/candidates/popularity; materialize labels trước khi
  nhả split/outcomes/f14. Gold được materialize trước khi nhả kết quả snapshot.
  `ExitStack` thu hồi cache do lần chạy này sở hữu cả khi có lỗi.
- Prefix chỉ đưa session_key/event_time/event_type vào groupBy timestamp.
  Mỗi timestamp có ít nhất một tương tác nên cutoff T không thể nằm sau timestamp
  thứ T. Giữ tối đa `max(T)` nhóm timestamp trước Window cumulative; giữ nguyên
  count của từng nhóm để không bỏ sót tie. API nhiều T vẫn hỗ trợ T=2..8.
- Outcomes vẫn tính trên mọi event của phiên để kiểm tra completeness và nhãn.
  Popularity vẫn dùng lịch sử trước ngày bắt đầu phiên, kể cả view thiếu session.
  Giữ kiểm tra purchase trước/tại cutoff, feature ID và toàn bộ validation.
- `ML11_STAGE <step> START/DONE/FAILED` ghi thời gian, số dòng sau action;
  outcomes ghi max và percentile xấp xỉ p50/p95/p99 số event mỗi phiên.
  Ngoại lệ tiếp tục được ném ra, không retry để che lỗi.

`features.py` đã tổng hợp view/cart/remove cùng lượt trên prefix tối đa 8 event;
`popularity.py` đã tổng hợp theo ngày trước Window và không tạo tích Descartes.
Không cần đổi hai module này trong bản tối ưu hiện tại.

## Kiểm thử local

Dùng môi trường Spark 3.5.7 hiện có; môi trường local này dùng Java 11 và Python
3.11, chưa xác minh Python 3.10 theo pin dự án. Không cài hoặc nâng dependency.

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON=/home/nvbao/miniconda3/envs/cvision/bin/python
"$PYSPARK_PYTHON" -B -m unittest discover -s tests/unit -p 'test_epp*.py' -v
"$PYSPARK_PYTHON" -B -m unittest discover -s tests/integration -p test_ml11_snapshot.py -v
"$PYSPARK_PYTHON" -B -m unittest discover -s tests/integration -p test_epp_prefix.py -v
```

Kỳ vọng snapshot: 7 phiên audit, 3 feature, đủ 14 giá trị đúng oracle, nhãn
0/1/NULL đúng, không còn cache thuộc job khi thoát context. Fixture mở rộng thêm
2.000 event tương lai cho buyer và 2.000 event tại cutoff cho phiên tie;
vẫn phải giữ kết quả feature và trạng thái audit như fixture gốc.
Prefix suite đối soát notebook cho T=2..8, timestamp ties, future mutation,
repartition, đầu vào rỗng và mapping sai.

## Gate cluster riêng — chưa thực hiện

Trước khi submit, TV1 kiểm tra dung lượng/inode tại `yarn.nodemanager.local-dirs`
thực tế trên từng worker bằng `df -h` và `df -i`. Không suy ra dung lượng executor
từ ổ đĩa driver. DISK_ONLY giảm heap dành cho cache nhưng tăng I/O và nhu cầu ổ
đĩa; không bảo đảm join/sort/shuffle hết OOM. Top-K không loại nhu cầu đọc/aggregate
toàn bộ tương tác đầu vào. Chưa đo speedup, peak heap hay spill trên dữ liệu thật.

`unpersist(blocking=True)` thu hồi cache của DataFrame; không bảo đảm tất cả file
shuffle của lineage được xóa ngay. Shuffle có vòng đời riêng và có thể tồn tại
khi Spark còn giữ tham chiếu. Không coi đầy đĩa là tín hiệu Spark sẽ tự xóa đủ
shuffle rồi tiếp tục: ghi có thể lỗi, partition mất có thể phải tính lại, và
application có thể thất bại. Cache không phải checkpoint bền vững để resume
qua lần submit mới. Nếu worker đã đầy, chưa chạy full với DISK_ONLY.

Nguồn đối chiếu: [Spark 3.5.7 persistence và shuffle](https://spark.apache.org/docs/3.5.7/rdd-programming-guide.html#shuffle-operations),
[thư mục local trên YARN](https://spark.apache.org/docs/3.5.7/running-on-yarn.html#important-notes).

Kiểm tra HDFS input bằng fsck chỉ đọc tại location Silver thực tế; phân biệt
under-replicated block với missing/corrupt block. Dừng nếu input thiếu/không đọc
được. Không dùng tùy chọn sửa/xóa HDFS, Delta hoặc checkpoint.

Sau khi đủ dung lượng và Silver hợp lệ, chạy fixture YARN:

```bash
PYTHONPATH="$PWD" bash scripts/submit.sh cluster tests/integration/test_ml11_snapshot.py --batch-id ml11_fixture_t05
```

Kỳ vọng `ML11_FIXTURE_PASS`, mọi test PASS và exit code 0. Sau đó smoke dữ liệu
thật không ghi Gold; chỉ full MERGE khi snapshot đầy đủ, ổn định và một writer.
Nghiệm thu full cần `EPP_ML11_MERGED`, exit 0 và kiểm tra schema/count/key/label
Gold; chỉ sau đó mới training. Fixture không thay thế nghiệm thu cluster.

Lưu ý cấu hình: tại lúc bắt đầu chỉnh code, `configs/cluster.yaml` đã có thay đổi
của người dùng với driver `1536m`, khác `512 MB` trong nội dung chat đính kèm.
Bản này không sửa cấu hình; executor vẫn 3 × 1 core × 1024m, overhead 384m,
shuffle 24 trong file hiện có. Đối chiếu cấu hình submit thực tế với owner trước
full run; không tự chọn lại mức RAM.
