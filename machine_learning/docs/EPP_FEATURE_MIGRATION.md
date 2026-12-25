# Đề xuất chuyển `gold.purchase_features` sang EPP v4

Trạng thái: leader đã duyệt hướng chuyển schema theo xác nhận trong chat; **chưa có bằng chứng backup, diễn tập Delta hoặc cutover cluster**. Không chạy migration hay thay view trên cluster khi job ingest còn hoạt động. Tài liệu này không phải bằng chứng bảng đã được chuyển.

## 1. Những gì thay đổi

- `contracts/tables.json` và `contracts/create_tables.sql` mô tả lại `gold.purchase_features`: Cosmetics, 14 feature EPP DOUBLE, `observation_interaction_count`, `label_exclusion_reason`, `feature_updated_at` và metadata. Policy mặc định T=5 `epp_v4_cosmetics_t05`.
- `feature_id` = SHA256(Spark `to_json(array(session_key, observation_time UTC theo mẫu ISO 6 số lẻ và Z, policy_version))`); policy mã hóa T. Cutoff đổi tạo ID mới. Code EPP trước đây hash session/T/policy; không giả định ID cũ tương đương ID mới.
- Writer yêu cầu bảng đích đã khởi tạo đúng **thứ tự và kiểu cột**, không tự tạo bảng. Job nhận `--stable-full-snapshot` hoặc `CLICKFLOW_EPP_STABLE_FULL_SNAPSHOT=1`, chỉ xác nhận sau khi kiểm tra Silver đầy đủ, ổn định và writer đã dừng. Flag/biến không tự kiểm chứng điều kiện này.
- Writer ghi snapshot đầy đủ một nguồn/policy qua một Delta MERGE, đổi `is_current=false` cho feature cũ không còn trong snapshot. Snapshot rỗng bị chặn; không dùng job này cho batch con. Mỗi lần ghi cập nhật `feature_updated_at`; view chỉ hiện prediction có `scored_at > feature_updated_at` của current feature và model ACTIVE. Chạy lại feature có thể tạm ẩn prediction cho đến khi inference lại. Phải dùng thời gian UTC đồng bộ và kiểm tra hành vi trên môi trường thực.
- Job train lọc current features. EPP hiện chỉ tạo observation cho session/split đủ điều kiện, không chứng minh inference cho phiên đang mở. Job train in metric, chưa triển khai ghi `gold.ml_evaluation`.
- DDL view trong repo được thay đổi, nhưng `CREATE VIEW IF NOT EXISTS` **không cập nhật view đang tồn tại**. `scripts/init_tables.py` cũng không migrate bảng cũ. Không chạy init để thay thế migration.

## 2. Dependency và nguy cơ cần rà soát

| Thành phần | Ảnh hưởng / chủ trì |
|---|---|
| Feature writer và schema | TV4: job yêu cầu schema mới, ổn định Silver và snapshot đầy đủ. |
| Train/predict/registry | TV4: model cũ, source, policy, vector và hash không tự tương thích; chỉ kích hoạt model được kiểm thử trên EPP mới. |
| Predictions/view | TV4 + TV3: view cũ không có kiểm tra `feature_updated_at`; phải cập nhật đồng bộ, kiểm tra quyền và cache BI. |
| Notebook, SQL Lab, dashboard, các job khác | TV3/TV4: tìm mọi tham chiếu cột v1; ngừng hoặc sửa consumer trước cutover. |
| Submit wrapper và Airflow | TV1/TV2: `scripts/submit.py` chưa truyền tham số job tùy chọn; job nhận xác nhận snapshot qua biến môi trường cho T=5/bảng mặc định. TV1/TV2 phải kiểm thử đường submit và không bật DAG trước nghiệm thu. |
| Legacy ML04–06 | API/test v1 cũ không đồng bộ module EPP hiện tại; cần chủ sở hữu quyết định lưu trữ/tách fixture, không coi là test EPP đang đạt. |

Không map feature cũ sang EPP chỉ bằng đổi tên: đơn vị và cách tính không tương đương. Bảng cũ từng trả về rỗng qua một `LIMIT 1` trong phiên chat, nhưng phải đo lại tại thời điểm freeze; không coi đó là backup hay bảo đảm mãi rỗng.

## 3. Preflight và backup trước cutover

1. TV1/TV2 xác nhận app hiện hành đã kết thúc, tạm dừng theo quy trình đã duyệt tất cả feature/inference/consumer liên quan và không có writer đồng thời. Xác nhận dữ liệu Silver ổn định tại snapshot được chọn; ghi commit, UTC, app IDs và phân quyền.
2. Chạy các truy vấn chỉ đọc: `DESCRIBE EXTENDED gold.purchase_features`, `DESCRIBE DETAIL gold.purchase_features`, `DESCRIBE HISTORY gold.purchase_features`; lưu nguyên kết quả. Cụm người dùng trả `[DELTA_OPERATION_NOT_ALLOWED]` cho `SHOW CREATE TABLE gold.purchase_features`, vì vậy không dùng câu này để thu thập DDL; đối chiếu schema/location với file DDL cũ ở commit đang chạy. Có thể thử `SHOW CREATE TABLE gold.v_purchase_predictions` riêng cho view và nếu không hỗ trợ thì ghi nhận lỗi, lấy định nghĩa view từ metadata/catalog hoặc commit đã triển khai và đối chiếu với owner. Kiểm tra version Delta, location, schema và dependency thực tế. Kiểm tra `gold.purchase_predictions`, registry, model artifacts và các view/job/dashboard tham chiếu trước khi chốt phạm vi backup.
3. Đếm và đối chiếu key/data của bảng cũ theo snapshot cố định trong cửa sổ riêng. Nếu có dữ liệu, không xóa/chuyển đổi bằng cast tùy ý; thống nhất lưu lịch sử v1 và phương án phục hồi. Truy vấn lớn chỉ chạy khi có tài nguyên và đã thống nhất lịch.
4. TV1 tạo **backup độc lập**, bao gồm dữ liệu và metadata cần khôi phục (bảng feature, view definition và mọi dependency có thể thay đổi), tới URI riêng đã được duyệt, không ghi đè. Lưu cách khôi phục, version/snapshot và quyền. Chỉ coi backup thành công khi đọc lại, so schema, count và key/checksum phù hợp, rồi diễn tập khôi phục tại namespace riêng. Time travel/Delta history đơn lẻ không thay cho backup độc lập.
5. Tạo bảng EPP shadow trong namespace/location test riêng, không trỏ location cũ. Khởi tạo đúng schema từ DDL EPP đã duyệt; chạy fixture local trước, sau đó cluster sandbox. Kiểm tra Delta schema/location, full-snapshot MERGE, retry, session ineligible, cutoff đổi, prediction stale, fail/retry và no-leakage. Đối chiếu bằng key/vector chứ không chỉ số dòng.

## 4. Cutover và rollback

Sau khi test và backup đạt, TV1/TV2/TV3/TV4 thống nhất thời điểm ngừng writer/reader và phương án cutover cụ thể theo catalog thực tế. Thay đổi bảng dùng chung và cập nhật view là nhiều thao tác, **không có transaction liên bảng tự động**; giữa các thao tác phải giữ consumers dừng, chỉ mở sau khi kiểm chứng. Mọi thao tác drop, replace hoặc thay location trên cluster cần phê duyệt rõ và backup đã xác minh; không đưa lệnh phá hủy vào script tự chạy.

Kiểm tra sau cutover: `DESCRIBE EXTENDED`, schema chính xác, location đúng, quyền, `SHOW CREATE TABLE` của view, registry, feature count/key/policy, prediction cũ bị ẩn và prediction mới được đọc sau inference. Đối chiếu với shadow theo key/vector. Chỉ bật lại scheduler sau khi xác minh từng owner.

Nếu lỗi: dừng writer/consumer, giữ nguyên log và snapshot; TV1 thực hiện rollback theo phương án đã diễn tập để phục hồi cả bảng lẫn view và dependencies từ backup độc lập. Không tự xóa Delta log/checkpoint hoặc dùng vacuum để xử lý lỗi. Ghi lại trạng thái từng thao tác vì cutover không nguyên tử.

## 5. Lệnh kiểm thử local

```bash
/home/nvbao/miniconda3/envs/cvision/bin/python -B -m unittest discover -s tests -v
JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=/home/nvbao/miniconda3/envs/cvision/bin/python /home/nvbao/miniconda3/envs/cvision/bin/python -B -m unittest discover -s tests/integration -p test_ml16_epp_validation.py -v
```

Đây là lệnh fixture cho workspace đang kiểm tra, không phải lệnh cluster. Chúng không thay thế kiểm thử Delta MERGE, view và rollback. Khi thiếu JAR Delta hoặc cluster sandbox, ghi BLOCKED thay vì tuyên bố migration đã đạt.
