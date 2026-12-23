# ClickFlow — Fast Resume V3.1 (MERGE tuning)

## Phạm vi

Bản vá nâng cấp V3 hiện có, chỉ thay `pipelines/silver_events/run_range.py`.
Các route Cosmetics historical/incremental có ngày bắt đầu >= 2019-12-01
dùng V3.1. Route tháng 10/11 và các source khác giữ V3. Không đụng Spark
application đã submit. Không đổi schema, HDFS, DAG, Airflow DB, cluster.yaml,
state helper, manifest, data quality, group size (12), route/audit và ID.

Bằng chứng live (DESCRIBE DETAIL/HISTORY, Spark 3.5.7, Delta 3.3.0):
- Bronze 141 files, 941075149 bytes; fact 133 files, 942759501 bytes.
  Cả hai không partition/clustering.
- Bronze version 21: 317553 insert, merge 1167211 ms; Silver version 18:
  555695 insert, merge 1616607 ms. Cả hai numTargetFilesRemoved=0,
  numTargetRowsCopied=0. scanTimeMs=0 không chứng minh không đọc target;
  rewriteTimeMs bao gồm đường insert-only, không phải chỉ ghi ổ đĩa.
- Không thêm batch/date vào khóa MERGE và không thay bằng append mù:
  event_id toàn cục phải giữ nguyên.

## Thay đổi

`tuned_merge()` giữ nguyên SQL insert-only:

    MERGE INTO target t USING source s ON t.event_id=s.event_id
    WHEN NOT MATCHED THEN INSERT *

Đặt shuffle partitions=24 chỉ trong MERGE bronze.events và silver.fact_events;
khôi phục giá trị cũ trong finally ngay cả khi có lỗi. Metrics/quarantine
giữ 12; các bước khác giữ 12 như V3. AQE không thay đổi. 24 là mức thử
nghiệm để giảm kích thước shuffle mỗi task, không tăng CPU hoặc executor.
Có thể tăng số task/file và overhead mạng; không cam kết nhanh hơn.
Các log FAST_MERGE_CONFIG, FAST_MERGE_START, FAST_MERGE_DONE cho phép
so sánh thời gian từng bảng. FAST_STEP và log đối soát cũ giữ nguyên.

## Cài đặt (cf-master, tài khoản clickflow)

Đặt ZIP trong home. Dùng thư mục bản vá riêng, không unzip vào repo.

    source ~/clickflow_env.sh
    source /opt/bigdata/venv/bin/activate
    cd ~/ClickFlow_Starter_Kit
    export AIRFLOW_HOME="$HOME/airflow-clickflow-resume"
    export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"
    export AIRFLOW__CORE__DAGS_FOLDER="$AIRFLOW_HOME/dags"
    export CLICKFLOW_DRIVER_HOST="100.102.28.29"
    mkdir -p "$HOME/merge-v3_1"
    unzip -o "$HOME/ClickFlow_Phase3_Merge_V3_1.zip" -d "$HOME/merge-v3_1"
    bash "$HOME/merge-v3_1/install_merge_v3_1.sh" --check "$PWD"

--check là read-only, có thể chạy khi tháng 11 đang chạy.
Nếu STOP do hash khác, gửi hash và diff để xem xét; không ép ghi đè.

Pause để không chạy task kế tiếp (không dừng task hiện tại):

    airflow dags pause clickflow_cosmetics_historical
    airflow dags pause clickflow_cosmetics_incremental

Chờ tháng 11 thành success của đúng DAG Run (RANGE_PASS và ROUTE_COMPLETE):

    airflow tasks states-for-dag-run clickflow_cosmetics_historical \
      'manual__2026-12-21T01:02:38.911632+00:00'
    yarn application -list -appStates RUNNING,ACCEPTED
    pgrep -af 'orchestration.phase3_cosmetics|pipelines/silver_events/run_range.py|phase3_master_runner.sh' || true

Nếu december.stage_month đã bắt đầu, để xong bình thường, vẫn pause.
Chỉ install khi không còn writer phase3 đang chạy hoặc queued, November
success, và chưa có December Bronze/Silver đang chạy. Không cần dừng
Thrift hay job ML/Gold của thành viên khác nếu không ghi cùng bảng.
Xác nhận không có writer thủ công ở host khác. Nếu December transform
đã chạy, không kill để đổi phiên bản; chờ ranh giới task tiếp theo.
Installer có khóa local phase3_writer.lock, không thay thế việc xác nhận
không có writer ngoài host/coordinator.

    bash "$HOME/merge-v3_1/install_merge_v3_1.sh" --install "$PWD"

Ghi lại V3_BACKUP. Chỉ khi MERGE_V3_1_INSTALLED (hoặc already installed):

    airflow dags unpause clickflow_cosmetics_historical

Giữ incremental paused. Không Trigger new Run, không Clear thành công,
không restart scheduler, không yarn kill, không đổi cấu hình Hadoop.

## Theo dõi

    LOGDIR="$AIRFLOW_HOME/logs/dag_id=clickflow_cosmetics_historical/run_id=manual__2026-12-21T01:02:38.911632+00:00/task_id=december.bronze_to_silver"
    LOG=$(find "$LOGDIR" -name 'attempt=*.log' | sort -V | tail -1)
    watch -n 30 "grep -E 'FAST_RESUME|FAST_MERGE_|FAST_GROUP_START|FAST_STEP|FAST_BRONZE_DONE|RANGE_GROUP|RANGE_PASS|ROUTE_COMPLETE' '$LOG' | tail -20"

Chạy khi task December Bronze-to-Silver đã tạo log; lấy lại LOG khi retry.
Kỳ vọng FAST_RESUME version=3.1, FAST_MERGE_CONFIG 24/12. Không cần skip
batch của November trong December: mỗi route có manifest riêng.

So sánh theo group fresh gần kích thước, tốc độ mạng và tải YARN tương
đương: FAST_STEP merge (Bronze + Silver), thời gian/100k rows, FAST_MERGE_DONE
từng bảng, Spark UI Shuffle read/write, spill memory/disk, task duration,
và DESCRIBE HISTORY numTargetFilesAdded. Kiểm tra cả RANGE_GROUP seconds,
không chỉ từng MERGE. Nếu không giảm, rollback ở ranh giới task tiếp theo.

## Rollback (không reset tiến độ)

Pause cả hai DAG, chờ task writer kết thúc, kiểm tra lại trạng thái.
Dùng đúng path V3_BACKUP mà installer in ra, ví dụ:

    bash "$HOME/merge-v3_1/install_merge_v3_1.sh" --rollback "$PWD" \
      '/home/clickflow/ClickFlow_Starter_Kit/runtime/merge-v3-backup.XXXXXX/run_range.py'

Thay path ví dụ bằng path thực tế. Sau MERGE_V3_ROLLBACK_OK unpause Historical.
Không quay lui version Delta, không xóa bất kỳ file HDFS nào. Resume vẫn dựa
vào manifest/commit như V3. Nếu task thất bại, chỉ retry task đó theo đúng
run và trạng thái Airflow, không reset upstream success.

## Kiểm thử

8 unit test V3.1 (FakeSpark/AST, không dùng cluster): scope tháng, SQL keys
không đổi, 24/12, phục hồi config khi lỗi, log và exception propagation.
8 test state/reconciliation từ V3 đạt. Installer thử trên repo giả:
check không ghi, lock từ chối, backup/install/idempotence/rollback thành
công, hash khác dừng không overwrite. Syntax Python/shell đạt.
Chưa chạy integration Spark/Delta thực tế, chưa đo speedup production.
