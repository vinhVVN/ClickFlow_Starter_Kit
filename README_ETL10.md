# ClickFlow — ETL10: Incremental release gate (2026-12-24)

## Scope

Patch đề xuất cho coordinator hiện tại, không tạo mới DAG, không đổi config, không cài lại Airflow, không thay đổi Spark/Delta, không ghi dữ liệu trong lúc apply/test. Historical đã audit PASS: 19,962,564; UTC exclusive coverage 2020-02-25. Incremental routes: 25–27/02/2020 (457,190 records tổng); Replay via Kafka: 28–29/02/2020 (273,086 records). Không xử lý Replay bằng coordinator. Ngày 25 chỉ được release sau khi TV3/TV4 thống nhất cửa sổ ghi; ngày 26–27 giữ cho demo. Không dùng patch để rerun Historical.

Đối chiếu GitHub main:
- orchestration/phase3_cosmetics.py blob 2325d408239a49787509feade0158543b3bb8651
- configs/phase3_cosmetics.json blob 05caf1b2fe51f00d4407422daf712ff93399ef89
- orchestration/dags/clickflow_cosmetics_dags.py blob b46a08a53182f8088c0b9de6ef6ad3223adb6c57
- pipelines/silver_events/run_range.py: V3.1 (giữ nguyên)

## Apply trên cf-master (scheduler / worker thực tế)

Xác nhận DAG incremental paused, không có task incremental đang chạy/queued; không ngắt job TV3/TV4. Đảm bảo runner Airflow trỏ đúng repo. Không git pull hoặc overwrite V3.1. Giả sử đã giải nén ZIP vào ~/etl10_release_gate.

```bash
source ~/clickflow_env.sh
source /opt/bigdata/venv/bin/activate
cd ~/ClickFlow_Starter_Kit
export AIRFLOW_HOME="$HOME/airflow-clickflow-resume"
export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"
export AIRFLOW__CORE__DAGS_FOLDER="$AIRFLOW_HOME/dags"
export CLICKFLOW_DRIVER_HOST=100.102.28.29
git status -sb
airflow dags list-runs -d clickflow_cosmetics_incremental
airflow variables get clickflow_phase3_runner
airflow dags pause clickflow_cosmetics_incremental
git apply --check ~/etl10_release_gate/ETL10_release_gate.patch
```

Nếu check không thành công: DỪNG, không dùng --reject/--force. Đối chiếu coordinator đang deploy. Nếu thành công:

```bash
git apply ~/etl10_release_gate/ETL10_release_gate.patch
git diff -- orchestration/phase3_cosmetics.py
mkdir -p runtime
printf '%s\n' HOLD > runtime/.etl10_release_through.tmp
mv runtime/.etl10_release_through.tmp runtime/etl10_release_through.txt
python -m unittest discover -s tests -p test_etl10_release_gate.py -v
python -m orchestration.phase3_cosmetics incremental
```

Kỳ vọng 9 tests OK và INCREMENTAL_HOLD no date approved. Lệnh cuối test HOLD thực tế chỉ đọc cấu hình local, lấy writer lock local, không liên hệ HDFS/Spark. Không chạy nếu writer lock đang bị giữ. Đã test trên bản sao mã nguồn GitHub, chưa chạy trên cluster thật. Test staging có sẵn: 3/3 PASS trên bản sao.

## Gate hoạt động

File runtime/etl10_release_through.txt là approval local đúng host runner. Thiếu file/HOLD/rỗng => no-op, không liên hệ HDFS, không ghi bảng. 2020-02-25 chỉ cho phép route 25; 26 và 27 tiếp tục HOLD. 2020-02-26 cho phép prefix đến 26; ngày 27 dùng cho hoàn thiện sau demo. Ngày ngoài các route Incremental => lỗi. Chỉ chạy route chưa có done marker đầu tiên theo kế hoạch, mỗi DAG run tối đa một route. Sau 27, audit tổng hợp chỉ chạy nếu cả 3 done.

Chặn CLI coordinator 'run' cho Incremental để tránh bỏ qua gate. Gate không phải access control: gọi Spark trực tiếp hoặc chạy code cũ/khác host vẫn có thể bypass. Writer lock local + Airflow pool không khóa writer ngoài Airflow. Không chạy các writer song song trên các bảng dùng chung. HOLD không dừng route đã bắt đầu; chờ task hiện tại kết thúc. Không unpause nếu chưa xác nhận runner và không có active/queued run ngoài dự kiến.

## Khi đã được duyệt nghiệm thu ngày 25

1. TV3/TV4 xác nhận không có job downstream đang đọc hoặc ghi vùng bị ảnh hưởng; cố định snapshot Historical và coverage exclusive 2020-02-25. TV1 kiểm tra HDFS replica hỏng nếu còn, không tự xóa block.
2. Đọc các ready/done/audit markers trong /lakehouse/staging/_phase3_cosmetics_v2; Historical PASS, cả 3 route Incremental và Replay staged, chưa done; kiểm số records của route 25; tổng Incremental 457190, Replay 273086.
3. Sau khi xác nhận, viết atomic approval:
```bash
printf '%s\n' 2020-02-25 > runtime/.etl10_release_through.tmp
mv runtime/.etl10_release_through.tmp runtime/etl10_release_through.txt
airflow dags unpause clickflow_cosmetics_incremental
```
Scheduler mỗi 15 phút; xem task process_next_approved_day. Không trigger thêm khi active. Dự kiến INCREMENTAL_RELEASED, RANGE_PASS, ROUTE_COMPLETE feb_incremental_25. Kế tiếp scheduler HOLD ngày 26. Pause DAG sau khi task kết thúc; đặt HOLD bằng atomic mv. Không reset marker/checkpoint/table.

Verify chỉ đọc bằng Beeline: manifest route 25 hoàn tất, input = valid+quarantined, event_id unique trong ngày, source_progress.complete_through = 2020-02-26 (exclusive), không có rows ngày 26–29; đối chiếu số input với ready marker. Lưu log và application ID; không audit Historical lại. No-op done marker chứng minh coordinator không submit trùng nhưng chưa chứng minh Spark retry; nếu cần, chạy lại đúng anchor của route 25 trong cửa sổ bảo trì đã duyệt khi DAG paused, không writer khác, kiểm RANGE_RESULT inserted=0 và coverage không đổi. Không chạy retry nếu chưa xác nhận trạng thái route hoàn chỉnh và điều kiện bảo trì.

## Hoàn tất demo

Ngày 26 và 27 chỉ release theo từng mốc được duyệt. Sau route 27 audit scope incremental phải PASS với input 20,419,754 và valid+quarantined bằng input; complete_through 2020-02-28 exclusive; reserved_replay_records=273086, not_processed=273086. Không tự giả định valid tất cả mặc dù Historical không có quarantine. Giữ DAG paused + HOLD sau khi hoàn thành. Replay qua Kafka là công việc ETL riêng, chỉ làm khi được duyệt, giữ nguyên dữ liệu 28–29.

## Kiểm thử patch

9/9 unit tests control-plane (mock), 3/3 staging regression PASS. Không claim production PASS. Test không phát Spark job và không kết nối HDFS. 
