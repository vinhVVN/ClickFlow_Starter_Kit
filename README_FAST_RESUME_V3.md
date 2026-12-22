# ClickFlow — Fast Resume V3

Bản vá cho ClickFlow_Phase3_Fast_Resume.zip (V2), giữ nguyên HDFS, schema,
batch_id, event_id, route marker, Airflow DAG ID / Run ID. Không thay đổi DAG,
Airflow DB, các cấu hình cluster, phân vùng Delta, hay audit cuối kỳ.

## 1. V3 thay đổi gì?

* Đọc snapshot manifest một lần; bỏ qua SILVER_READY/PUBLISHED.
* BRONZE_READY: đọc Bronze đã commit, kiểm tra row count, event ID, namespace,
  unique ID, ingestion timestamp; không đọc lại staged chunks, không MERGE Bronze.
  Resume trực tiếp Silver. Điều này dựa trên Bronze bất biến và chỉ một writer.
* PREPARED/FAILED: vẫn kiểm tra SHA-256 của chunk, parse schema, đối soát ID,
  metadata và count. Gộp các kiểm tra payload/ownership/duplicates thành
  left join + grouped counts. Nếu Bronze đã ghi đầy đủ, không ghi lại
  và không thực hiện đối soát payload hai chiều lần thứ hai. Nếu thiếu,
  insert-only MERGE và một full-outer exact reconciliation theo batch.
* Fresh: không ép batch mới vào strict-retry chỉ vì một batch khác lỗi.
  Giữ fast path đã có, kiểm tra orphan và count/unique ID.
* Silver: classify một lần, giữ nguyên 12 luật DQ và schema; phục hồi các bảng
  fact, quarantine, metrics bằng exact null-safe payload join + scoped counts.
  Chỉ MERGE bảng còn thiếu (không sửa các dòng đã ghi); gom đối soát hậu ghi.
  Nếu không thiếu dữ liệu, chỉ hoàn tất transition trạng thái. Giữ kiểm tra
  quarantine payload và cross-table conflict trên recovery path.
* Cập nhật source_progress cuối route như V2; giữ audit cuối historical.
* Log mới FAST_STEP, FAST_BRONZE_REUSE, FAST_BRONZE_DONE, groups_total,
  FAST_RESUME version=3 và số batch theo 3 path.
* Group tối đa 12 chunks như cũ (không tăng áp lực lên driver). Có thể đổi
  thứ tự group giữa các path; group number là thứ tự của lần chạy hiện tại,
  không phải checkpoint. Batch ID/manifest mới là checkpoint.

Không bỏ MERGE chống trùng, không reset bảng, không bỏ dữ liệu lỗi.
Không ghi đè Delta table, không VACUUM, không xóa _delta_log.
Không đổi configs/cluster.yaml; giữ Driver 1536m và 3 executors nếu đang ổn định.
V3 không thay bước stage_month chưa chạy; raw CSV cần tồn tại để chuẩn bị
những tháng mới. HDFS replication là việc khác, không phải Bronze/Silver.

## 2. Hạ tầng và dừng an toàn

Chạy trên cf-master, account clickflow. Không tắt cf-worker2 nếu nó còn là
DataNode duy nhất chứa một số block. Xác nhận TV4 thực sự có replica, không
chỉ jps/YARN RUNNING. `Waiting for ...csv` trong setrep -w là chờ replication.
Không giảm replication để qua lỗi hoặc ngắt máy đang giữ bản sao cuối cùng.
Kiểm tra HDFS (missing/corrupt blocks, block locations và read path)
trước khi chạy lại; báo TV1 nếu còn dấu hiệu thiếu/hỏng replica.

Dùng đúng Airflow environment hiện tại (resume DB trên Master):
```bash
source ~/clickflow_env.sh
source /opt/bigdata/venv/bin/activate
cd ~/ClickFlow_Starter_Kit
export AIRFLOW_HOME="$HOME/airflow-clickflow-resume"
export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"
export AIRFLOW__CORE__DAGS_FOLDER="$AIRFLOW_HOME/dags"
export CLICKFLOW_DRIVER_HOST="100.102.28.29"
airflow config get-value database sql_alchemy_conn
airflow dags list-runs -d clickflow_cosmetics_historical
airflow dags pause clickflow_cosmetics_historical
airflow dags pause clickflow_cosmetics_incremental
yarn application -list -appStates RUNNING,ACCEPTED
pgrep -af 'orchestration.phase3_cosmetics|pipelines/silver_events/run_range.py' || true
```

Nếu tên Incremental khác, xác nhận bằng `airflow dags list` và pause đúng ID.
Pause không kill task đang chạy. Có thể để nhóm hiện tại kết thúc nếu
thấy sắp xong, rồi dừng job cũ bằng YARN application ID chính xác
(`yarn application -kill <application-id>` — thay bằng ID thực tế)
và đợi coordinator/task thoát. Không kill job khác của TV3/TV4.
Nếu CLI pause không hoạt động, sử dụng Airflow UI. Đảm bảo không có writer
manual hoặc Airflow chạy trên worker2/worker3. Nếu có nhóm đang viết dở,
V3 phục hồi từ manifest/Delta khi retry; không can thiệp vào transaction log.

Kiểm tra không còn job đang ghi Bronze/Silver trước khi cài.

## 3. Cài bản vá

Đưa ZIP vào home cf-master. Không giải nén đè trực tiếp repo.
```bash
mkdir -p "$HOME/fast-resume-v3"
unzip -o "$HOME/ClickFlow_Phase3_Fast_Resume_V3.zip" -d "$HOME/fast-resume-v3"
bash "$HOME/fast-resume-v3/install_fast_resume_v3.sh" "$HOME/ClickFlow_Starter_Kit"
```
Installer kiểm SHA-256 V2 gốc, cú pháp Python, khóa coordinator, sao lưu V2
và cài chính xác hai file Python. Nếu SHA-256 lệch: STOP, không dùng cp -f,
gửi hash/lỗi để xem diff. Không cần cài lại Airflow hoặc Spark.

## 4. Tiếp tục đúng DAG Run cũ

UI Airflow trên cf-master: chọn clickflow_cosmetics_historical, chọn đúng
run manual__2026-12-21T01:02:38.911632+00:00. Giữ nguyên success của
validate_sources_and_legacy và october.stage_month.
Nếu tháng 10 chưa xong: chọn october.bronze_to_silver, Clear. Chỉ chọn
Downstream nếu các task sau đang upstream_failed/chưa chạy; xác nhận
không có task success nào khác bị reset. Bỏ Past/Future/Upstream.
Nếu October đã success, không Clear October; tiếp tục task chưa xong.
Unpause Historical, giữ Incremental paused.

Tương đương CLI cho trạng thái cũ (October chưa thành công, toàn bộ downstream
chưa thành công). Không chạy lệnh nếu tình trạng đã thay đổi:
```bash
airflow tasks states-for-dag-run clickflow_cosmetics_historical \
  'manual__2026-12-21T01:02:38.911632+00:00'
airflow tasks clear clickflow_cosmetics_historical \
  --task-regex '^october\.bronze_to_silver$' --downstream \
  --start-date '2026-12-21T01:02:38.911632+00:00' \
  --end-date '2026-12-21T01:02:38.911632+00:00'
# Chỉ xác nhận sau khi nhìn thấy đúng danh sách task cần clear.
airflow dags unpause clickflow_cosmetics_historical
```
Không Trigger DAG Run mới. Không chạy nohup orchestration ... song song.
Giữ scheduler đang chạy đúng AIRFLOW_HOME và CLICKFLOW_DRIVER_HOST.
Nếu scheduler đã dừng, start đúng environment trước khi unpause.

## 5. Xem tiến độ

```bash
LOGDIR="$HOME/airflow-clickflow-resume/logs/dag_id=clickflow_cosmetics_historical/run_id=manual__2026-12-21T01:02:38.911632+00:00/task_id=october.bronze_to_silver"
LOG=$(find "$LOGDIR" -name 'attempt=*.log' | sort -V | tail -1)
echo "$LOG"
watch -n 30 "grep -E 'RANGE_START|FAST_RESUME|FAST_GROUP_START|FAST_STEP|FAST_BRONZE_(REUSE|DONE)|ETL0[789]_DONE|RANGE_GROUP|RANGE_PASS|ROUTE_COMPLETE' '$LOG' | tail -20"
```

Log minh họa (số liệu thực tế tùy trạng thái hiện tại):
```
FAST_RESUME {"version":3,"skip_committed":24,"pending":73,"skip_records":1009118,...}
FAST_GROUP_START {"group":1,"groups_total":7,"chunks":12,"path":"bronze-ready",...}
FAST_BRONZE_REUSE ...
FAST_STEP {"layer":"silver","step":"classify_dq","seconds":...}
RANGE_GROUP ...
```
Tổng nhóm thật có thể khác 7 vì V3 tách state. Skip_committed có thể lớn hơn
24 nếu V2 đã commit thêm nhóm. ETL09_DONE + RANGE_GROUP xác nhận nhóm xong;
RANGE_PASS xác nhận route xong. TV3/TV4 có thể làm phần prototype trên
Silver đã commit, nhưng không coi historical là hoàn tất trước audit/handoff.
Không tự publish các batch chỉ BRONZE_READY.

## 6. Nếu lỗi

Pause hai DAG, đợi writer thoát. Giữ toàn bộ HDFS/manifest/Delta/Airflow DB.
Khôi phục riêng runner V2 bằng file V2_BACKUP mà installer in ra:
```bash
cp -p /duong/dan/V2_BACKUP/run_range.py pipelines/silver_events/run_range.py
```
Thay bằng đường dẫn thật. Helper V3 không được V2 import nên có thể giữ lại.
Resume lại task chưa xong như bước 4; V2 sẽ nhận diện batch đã commit.

## 7. Mức xác minh

Bản vá được xây dựng từ V2 gốc và Phase3 gốc. Kiểm tra cú pháp Python,
8 unit test không cần Spark (resume planner, exact counts, xung đột, duplicate,
orphan, zero-output), cài thử trên bản sao V2. Không có Spark/Delta/YARN
trong môi trường tạo ZIP, chưa chạy E2E trên HDFS thật; không khẳng định
thời gian tối ưu hay tính tương thích với repo đã sửa khác V2 gốc.
Cài đặt có guard, rollback runner không rollback dữ liệu.
Kiểm tra tùy chọn không khởi động Spark:
```bash
cd "$HOME/fast-resume-v3"
python3 -m unittest discover -s tests -v
```
