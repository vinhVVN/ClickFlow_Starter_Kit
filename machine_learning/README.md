# ML04–ML06 — local DataFrame pipeline (TV4)

Đích: dự đoán sau **đúng 3 event đầu**, trước purchase, theo policy `v1` và schema `gold.purchase_features`. Không thay stack, schema, nguồn hoặc lịch train. Production vẫn là Spark 3.5.7, Delta 3.3.2, Java 11, Python 3.10 ứng viên trong repo. Chỉ kiểm thử fixture ở bước này.

## Bắt đầu bằng notebook

Mở [`06_feature_label_split_local.ipynb`](../notebooks/06_feature_label_split_local.ipynb), chọn kernel Python 3.10 có PySpark 3.5.7/Java 11 và chạy từ trên xuống. Notebook có code định nghĩa hàm trực tiếp để chỉnh/thử trước, bảng event/prefix/audit, assertion giá trị feature, thí nghiệm sửa/xóa future event và demo temporal split. Dữ liệu mặc định chỉ là fixture nhỏ; các notebook 01–05 hiện có được giữ nguyên. Khi thống nhất logic mới đồng bộ lại module `.py` để tích hợp.

## Vì sao và cách gọi

Dùng Spark DataFrame để cùng logic có thể xử lý dữ liệu phân tán; không chuyển full dataset sang Pandas/Python. Window theo session xác định prefix. Event ID dùng để enumeration ổn định khi timestamp bằng nhau; tie giữa event 3/4 bị loại, không dùng ID để khẳng định thứ tự nghiệp vụ. Các phép count/sum/distinct chỉ đọc prefix đủ điều kiện.

```python
from machine_learning.features import build_dataset, FEATURE_COLUMNS
from machine_learning.split_dataset import dataset_counts

# spark do common.spark_session.get_spark(config, ...) cấp khi tích hợp.
# Mỗi DataFrame phải đúng contract, input keys unique, timezone Spark = UTC.
features, audit = build_dataset(
    events=spark.table('silver.fact_events'),
    sessions=spark.table('silver.fact_sessions'),
    progress=spark.table('silver.source_progress'),
    batch_id=batch_id,
    policy_version='v1',
)
audit.groupBy('source_id', 'status').count().show()
dataset_counts(features).show()
# Bước ML07 chỉ assemble FEATURE_COLUMNS. Không assemble mọi numeric column.
```

Output `features`: đúng thứ tự/cột/SQL type trong `contracts/tables.json`; label/split có thể NULL. `audit`: session_key, source_id, event_count, observation_time, status (`eligible`, `too_short`, `ambiguous_cutoff`, `already_purchased`). Missing session không được tạo feature/audit phiên; TV2 vẫn giữ event đó trong Silver, bên gọi cần đếm riêng event có `session_missing=true`.

`build_prefix_features` chạy riêng ML04, chưa cần sessions/progress; nhãn NULL, censored=true. `attach_labels` và `assign_temporal_split` có thể gọi độc lập. Các hàm lazy: chỉ tạo execution plan; cần action/test/write để thực thi. Không trả success của job chỉ vì tạo được DataFrame.

## Quy tắc dữ liệu

- Silver đầu vào giữ nguyên event ID và source namespace. Input event_id, session_key, progress source_id phải unique theo contract. Không truyền raw CSV hay batch chứa trùng event ID vào callable. Không xóa content duplicate có ID khác.
- `unique_categories`: distinct `category_code` quan sát ở prefix; NULL là `unknown` như Silver contract. Không join dim_products tương lai. Giá view hợp lệ (kể cả 0) mới vào avg/max; không có giá hợp lệ trả NULL, imputer ở ML07 fit train.
- Purchase trước/tại cutoff và tie event 3/4 bị loại; tie nằm hoàn toàn trong prefix vẫn tính được aggregate.
- Label chỉ xét purchase **cùng phiên/nguồn** trong `(observation_time, session_end]`. Đây là cửa sổ còn lại của phiên theo role, không tự đặt horizon 24 giờ. Phải có is_finalized=true, is_censored=false và coverage nguồn xác nhận `session_start >= coverage_start + 30m`, `session_end + 30m <= complete_through`. Thiếu metadata/coverage trả NULL, kể cả đã thấy purchase. Không suy coverage từ max event_time.
- Session metadata chỉ xác định label/split, không vào vector. Features vẫn tạo cho phiên mở để inference sau này; label NULL không được train/eval.
- Multi-category UTC: train `[01/10,21/10)`, validation `[21/10,27/10)`, test `[27/10,01/11)` năm 2019. Observation và toàn phiên phải nằm trong partition; `session_end+30m` phải **nhỏ hơn** biên cuối. Closure bằng đúng biên cũng loại để tránh chạm cửa sổ nhãn. Cosmetics, old feature, unknown label, censored và phiên cắt biên giữ split NULL.
- Bên gọi chỉ đưa **một current feature/session** vào split/training. Recompute cùng input cho cùng ID/vector; late event đổi cutoff cho ID mới. **ML11** phải invalidate current cũ (kể cả khi session trở thành ineligible), MERGE và kiểm thử retry trên Delta. Callable không thực hiện thao tác lưu trữ đó.

## Chạy test local

Từ repository root, dùng môi trường đã có đúng `requirements-local.txt` và Java 11:

```bash
python3 -m unittest discover -s tests -v
export JAVA_HOME=/path/to/java11
export PYSPARK_PYTHON=/path/to/python310
"$PYSPARK_PYTHON" -m unittest discover -s tests/integration -p test_ml_local.py -v
```

Suite Spark dùng `local[2]`, UTC, fixture nhỏ; SparkSession không bật Delta/Hive để không tải jar hoặc cần cluster. `collect()` chỉ xuất hiện trong test với fixture. Không có PySpark/Java/socket thì test báo ERROR, không skip/success giả. Xem báo cáo [ML04–ML06](docs/ML04_06_local_report.md) để biết lệnh thật và actual.

## Ranh giới bàn giao

ETL12 có thể gọi `build_dataset` bằng DataFrame; **chưa** có job production đọc/ghi Delta. CLI ba module chủ động trả lỗi `NotImplementedError` cho đến ML11, không coi như job đã triển khai xong. Một writer/table, cập nhật old/current, named-table MERGE, prediction invalidation và HDFS/YARN test phải làm tại ML11/ML13–14; không xuất CSV chuyển giao.

DOCX đính kèm đề xuất train 01–21/10 (val từ 22/10), khác role hiện tại. Code giữ role trong repo; đổi mốc cần leader duyệt và đồng bộ tài liệu/test. ML02 hiện có chỉ là khảo sát, chưa chứng minh problem spec/ML03 đã được duyệt. Đây là implementation local theo contract v1 hiện có; không tự đóng dependency hoặc nghiệm thu tích hợp.

Bước tiếp: review ML02/ML03 và khác biệt lịch với leader, rồi ML07 constant/LR trên split đã kiểm thử; ML11 kết nối Delta khi Silver/coverage/session thật sẵn sàng.

API đối chiếu: [Spark 3.5.7 functions](https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/functions.html).
