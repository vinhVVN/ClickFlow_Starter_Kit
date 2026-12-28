# Thực nghiệm Cosmetics bằng Pandas

## Cập nhật hiện tại: 3 tháng Train, 1 Validation, 1 Test

- Train: [01/10/2019, 01/01/2020); Validation: [01/01/2020, 01/02/2020); Test: [01/02/2020, 01/03/2020), UTC.
- Popularity = số view sản phẩm / tổng view nguồn từ các ngày **trước ngày bắt đầu phiên**. Ngày đầu không có lịch sử → 0. Có thể sử dụng view đã quan sát ở ngày trước trong Validation/Test; không sử dụng nhãn hoặc dữ liệu cùng ngày/tương lai.
- Lưu count theo ngày trong `daily_products.parquet`, `daily_totals.parquet`; tra cứu cộng dồn lịch sử theo ngày trong từng partition, không groupby lại toàn bộ quá khứ ở mỗi mốc T.
- `FEATURE_RUN_NAME = "features_v3_daily"`, implementation `pandas_prefix14_daily_popularity_v3_1`. Session/schema snake_case_v2 giữ nguyên; cache v2/v3 cũ không bị sửa.
- Đã thực thi code cells tuần tự với `/home/nvbao/miniconda3/envs/cvision/bin/python /tmp/check_daily_popularity.py` trên sample session: 2.129 feature rows, fixture 14 feature và causal popularity PASS. Đã kiểm tra ngày đầu = 0, source isolation, thay đổi cùng ngày/tương lai không đổi lookup, phiên 01/10 vào Train, đối chiếu lookup cộng dồn với phép cộng độc lập trên dữ liệu thật. Rerun CACHE HIT.
- Log: `runtime/epp_cosmetics/checks/daily_popularity_v3.log`. Đã xây bảng đếm lịch sử từ 32 partition; chỉ kiểm thử feature trên mẫu, chưa tạo feature full hoặc huấn luyện. RUN_ALL_PARTITIONS=True của người dùng được giữ nguyên.

Các mục v2 phía dưới là ghi chú lịch sử; giao thức ngày và Popularity hiện dùng mục này.

## Phiên bản hiện tại: snake_case_v2

Dùng duy nhất `01_sessionization.ipynb` cho chia phiên, chia tập theo thời gian, 14 feature và checkpoint. Toàn bộ cột DataFrame/Parquet đầu ra dùng tiếng Anh `snake_case`; mapping và ý nghĩa nằm đầu notebook. Đây là quy ước thông dụng, không phải một tiêu chuẩn quốc tế bắt buộc duy nhất.

- Nguồn Parquet vẫn giữ schema cũ; `RAW_TO_STANDARD_COLUMNS` đổi tên khi đọc, không sửa nguồn.
- `original_session_id` = phiên gốc; `session_id` = phiên sau tách; `session_segment_number` = số đoạn.
- `event_sequence_number`, `previous_event_gap_minutes`, `is_session_start`, `has_timestamp_tie` diễn đạt rõ thứ tự/khoảng nghỉ/cờ.
- `session_start_time_utc`, `session_end_time_utc`, `session_duration_minutes` dùng ở cấp phiên.
- `observation_view_count` thay T; `dataset_split` thay split; `purchase_label` thay label.
- Các feature đều snake_case, ví dụ `view_count`, `observed_duration_minutes`, `cart_event_count`; chỉ lấy 14 cột trong `FEATURE_COLUMNS` làm vector.
- Checkpoint mới: `sample_snake_case_v2_...` / `full_snake_case_v2_...`, con trỏ `current_run_snake_case_v2.txt`, feature dưới `features_v2`. Không dùng con trỏ hoặc artifact v1 cho schema mới.
- Đã sửa thứ tự tạo mẫu trước khi chia phiên và khai báo biến cho cell xem chi tiết. Bảng xem ẩn index, giữ tên tiếng Anh giống artifact.
- Kiểm chứng: chạy toàn bộ cell bằng Python trên mẫu, 1.989 feature rows; so sánh toàn bộ events/sessions/features với dữ liệu v1 sau đổi tên bằng `assert_frame_equal`: PASS, giá trị không đổi. Rerun dùng checkpoint, mtime không đổi. Log `runtime/epp_cosmetics/checks/snake_case_v2.log` và `snake_case_v2_resume.log`.
- Chưa chạy feature full dataset hoặc huấn luyện. Các ghi chú v1 dưới đây là lịch sử triển khai.


Bắt đầu với **01_sessionization.ipynb**. Notebook này độc lập, chia phiên theo khóa nguồn/người dùng/phiên gốc và khoảng nghỉ **> 30 phút**. Chưa tạo feature, nhãn hoặc model.

- Chạy các cell từ trên xuống bằng môi trường có Pandas, PyArrow và IPython.
- Mặc định đọc `data/processed/current_run.txt`, kiểm tra fixture rồi xử lý 1.000 phiên gốc đầy đủ trong `part_00.parquet`.
- Đặt `RUN_ALL_PARTITIONS = True` để xử lý tuần tự tất cả partition. Không ghép toàn dataset vào RAM.
- Kết quả lưu Parquet vào thư mục run mới dưới `runtime/epp_cosmetics/sessionization/`. Chỉ dùng run có `manifest.json`.
- Session ID nghiên cứu có thể thay đổi nếu dữ liệu đến muộn làm thay đổi phân đoạn; đây không phải cơ chế incremental production.

Các file 00–05 khác trong thư mục là **bản nháp cũ chưa hoàn thiện**, tạo trước khi thống nhất dùng Pandas. Không chạy chúng như pipeline nối tiếp notebook này.

## Kiểm tra ngày 20/12/2026

Môi trường: Python `/home/nvbao/miniconda3/envs/cvision/bin/python`, Pandas 3.0.6, PyArrow 26.0.1.

- `nbformat.validate` và compile từng code cell: PASS.
- Fixture: 11 dòng → 10 event hợp lệ + 1 rejected; 6 phiên, đúng expected. Các kiểm tra timeout, tie, namespace, qua ngày, thứ tự đầu vào, timestamp lỗi, record trùng và đầu vào rỗng: PASS.
- Dữ liệu thật, input run `7563a4e7`: 1.000 phiên gốc, 5.666 event → 1.078 phiên, 0 rejected. Tổng event giữ nguyên; khoảng nghỉ trong phiên không vượt 30 phút.
- Đọc lại Parquet và đối chiếu DataFrame: PASS.
- Đã thực thi tuần tự toàn bộ code cell bằng Python trong cùng namespace; Jupyter kernel chưa chạy được do sandbox không cho mở socket. Chưa chạy toàn bộ 32 partition.
- Log: `runtime/epp_cosmetics/checks/sessionization_cells.log` (artifact local, không commit).

Bước tiếp theo cần thống nhất: thời điểm quan sát và nhãn mua sau thời điểm đó.

## Phần tiếp nối trong cùng notebook: 14 đặc trưng và checkpoint

`01_sessionization.ipynb` hiện gồm toàn bộ luồng ở các mục 1–16:

1. Chia session (>30 phút), lưu events/sessions/rejected và manifest.
2. Chia thời gian ở cấp phiên: Train 08/10–31/12, Validation tháng 01, Test tháng 02 (UTC). Phiên cần đóng nhãn trước cuối tập. Mọi T của một phiên kế thừa cùng split.
3. Popularity chỉ từ view ngày 01–07/10 trên toàn bộ nguồn sạch, đọc batch 100.000 dòng. Lưu bảng sản phẩm riêng.
4. Tạo 14 feature với đúng tên đã thống nhất, `OBSERVATION_WINDOWS = list(range(1, 21))`. T đếm view; chỉ giữ cutoff trước lần mua đầu tiên. Lưu theo partition và kèm coverage từng T.

Các checkpoint feature ở `<session_run>/features_v1/`:

- `01_temporal_split/`: session, split, label và lý do loại.
- `02_popularity/`: popularity cố định trước Train.
- `03_features/`: 14 feature + session_id/source_id/T/observation_time/split/label, coverage.

Notebook tự đọc con trỏ `runtime/epp_cosmetics/sessionization/current_run.txt` ở lần chạy sau. Hoặc chỉ định `SESSION_CHECKPOINT`. Đặt `REUSE_SESSION_CHECKPOINT = False` nếu muốn session run mới, ví dụ khi chuyển mẫu sang full. Đổi cấu hình feature thì chọn `FEATURE_RUN_NAME` mới. Mỗi stage chỉ được dùng lại nếu có `_SUCCESS.json` và artifact khớp metadata; input/config khác sẽ báo lỗi. Không cần tính lại những stage đã hoàn tất.

### Kiểm tra bổ sung 20/12/2026

- Fixture tính tay đủ 14 feature, đổi future event, cutoff tie, purchase tại cutoff, missing product/category, sản phẩm mới, cart đồng timestamp và biên thời gian: PASS.
- Mẫu session đã tạo: 643 Train, 218 Validation, 154 Test; 63 phiên ngoài khoảng Train hoặc vượt biên. Tạo **1.989 dòng feature** trên các mốc 1–20. Đây là mẫu kiểm tra, chưa phải thực nghiệm model full dataset.
- Đã tính popularity từ lịch sử của đủ 32 partition; chưa tạo feature cho full dataset.
- Chạy lần thứ hai: CACHE HIT cho chia phiên và cả 3 stage feature; mtime của tất cả checkpoint không đổi.
- Chạy code cell tuần tự với `/home/nvbao/miniconda3/envs/cvision/bin/python /tmp/run_prefix_notebook.py`; log tại `runtime/epp_cosmetics/checks/prefix14_cells.log`, log resume tại `prefix14_resume.log`. Chạy bằng Python trực tiếp, không tuyên bố Jupyter kernel đã chạy.
- Chưa fit imputer/scaler/model, chưa tính metric hiệu quả dự đoán. Coverage 01/10–01/03 là điều kiện của nguồn đầu vào cần đảm bảo khi chạy dataset khác/thiếu file.

## Chọn nơi lưu (cập nhật 20/12/2026)

Các đường dẫn được gom tại cell cấu hình đầu:

```python
CACHE_ROOT = Path("runtime/epp_cosmetics")
SESSION_FOLDER = "sessionization"
FEATURE_ROOT = None
FEATURE_RUN_NAME = "features_v2"
SPLIT_FOLDER = "01_temporal_split"
POPULARITY_FOLDER = "02_popularity"
FEATURES_FOLDER = "03_features"
```

Path tương đối được tính từ project; có thể dùng Path tuyệt đối. `FEATURE_ROOT = None` giữ các stage trong session run. Nếu chọn FEATURE_ROOT riêng, đường dẫn là `<FEATURE_ROOT>/<session_run_name>/<FEATURE_RUN_NAME>/`, tránh trộn các input run. Notebook hiển thị bảng đường dẫn thực tế trước khi chạy stage.

Con trỏ session hiện tách theo chế độ: `current_run_snake_case_v2_sample.txt` và `current_run_snake_case_v2_full.txt`. Con trỏ cũ được đọc tương thích chỉ khi đúng mode. Đổi nơi lưu không tự di chuyển artifact cũ. Chọn SESSION_CHECKPOINT để dùng run cụ thể; chọn REUSE_SESSION_CHECKPOINT=False để tạo run mới.

Đã kiểm tra đường dẫn mặc định vẫn khôi phục mẫu cũ, checkpoint mtime không đổi; kiểm tra đường dẫn session và feature riêng, tên thư mục stage tùy chỉnh tạo đủ marker và 1.989 feature rows. Mẫu kiểm thử dùng RUN_ALL_PARTITIONS=False riêng trong runner, giữ cấu hình full người dùng trong notebook. Chưa chạy full feature. Logs: `runtime/epp_cosmetics/checks/cache_paths_default_resume.log` và `custom_cache_paths.log`.
