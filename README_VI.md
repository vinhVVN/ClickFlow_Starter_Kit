# ClickFlow — ANA12 Fast Incremental V2 (TV2)

## Phạm vi, trạng thái
- Nền: nhánh `integration/etl12-b` được đọc từ GitHub (không push, không sửa production).
- Patch gồm 5 file source và 1 fixture test. Legacy là mặc định; bật V2 thông qua DAG conf `fast_ana12:true`.
- Không đổi schema, ID, paths, route gate, writer lock, Kafka, model registry, dashboard views, publish pointer hay danh mục bảng.
- Không chạy Spark vào HDFS khi chuẩn bị patch. Đã kiểm tra git diff --check, git apply --check trên baseline lấy từ GitHub, apply vào bản sao và py_compile. Chưa chạy PySpark/Delta fixture hoặc benchmark do môi trường soạn patch không có PySpark/Delta. Bắt buộc thực hiện các gate dưới đây.
- Không đảm bảo một SLA cụ thể: Delta MERGE vẫn có thể rewrite nhiều files, Gold vẫn rebuild snapshot đầy đủ, customer journey vẫn cần toàn lịch sử. V2 giảm tính toán/validation lặp, không thay đổi chiến lược lưu trữ vật lý.
- Fast path chỉ hợp lệ nếu previous published snapshot là baseline đúng, history đã audit và immutable, không có writer khác. Thay đổi lịch sử ngoài route hoặc baseline không chắc chắn: dùng legacy, không bật V2.

## 0. Không sửa giữa chừng

Trên cf-master, ở đúng repo và venv:
```bash
cd ~/ClickFlow_Starter_Kit
airflow dags list-runs -d clickflow_master_dag
yarn application -list -appStates ACCEPTED,RUNNING
```
- Nếu run 14:16:11 ngày 26/12 vẫn đang running: đợi xong, hoặc phối hợp nhóm quyết định chấm dứt riêng app 0044 (mất phần chưa commit, có thể phát sinh retry; không đảm bảo nhanh hơn). Không cài patch khi app/DAG vẫn active.
- Nếu cần chuyển ngay, chỉ khi đã xác nhận chính xác app 0044 là clickflow-etl12b-business của run trên và TV3/TV4 không có writer liên quan: `yarn application -kill application_1797995394702_0044`. Sau đó đợi task và DAG chuyển terminal (failed/success), xác nhận process runner/driver đã thoát, writer lock rảnh. Không kill ứng dụng khác. Không clear task cũ giữa chừng.
- Chỉ có một writer: TV3/TV4 không chạy lịch sử, model, staging, publication đồng thời. Không tắt DataNode/Tailscale. Thrift server có thể khôi phục sau ETL theo runbook TV1/TV4.
- Chỉ dùng gate ngày đang được phê duyệt; không mở REPLAY khi chưa được duyệt demo.
```bash
pgrep -af 'orchestration.etl12b_runner|orchestration/validate_publish.py|pipelines/silver_events/run_range.py' || true
flock -n runtime/phase3_writer.lock -c 'echo WRITER_LOCK_FREE'
```
Nếu còn writer hoặc lock không rảnh: STOP.

## 1. Giải nén và patch

Copy ZIP lên master, giải nén ở thư mục riêng ngoài repo.
```bash
mkdir -p ~/ana12_v2_kit
unzip -o ~/ANA12_Fast_Incremental_V2_Kit.zip -d ~/ana12_v2_kit
cd ~/ana12_v2_kit
sha256sum -c SHA256SUMS

cd ~/ClickFlow_Starter_Kit
git status --short
git rev-parse --abbrev-ref HEAD
git apply --check ~/ana12_v2_kit/ANA12_Fast_Incremental_V2.patch
```
Nếu git apply --check fail: STOP, gửi output và git status; không dùng --reject, không reset mất code của nhóm. Nếu thành công:
```bash
git apply ~/ana12_v2_kit/ANA12_Fast_Incremental_V2.patch
git diff --check
git status --short
python -m py_compile pipelines/sessions/analytics_runtime.py \
 pipelines/sessions/build_sessions.py pipelines/gold/build_gold_analytics.py \
 orchestration/validate_publish.py orchestration/dags/clickflow_master_dag.py \
 tests/test_ana12_fast_v2.py
```

## 2. Test không chạm dữ liệu production

Fixture local Spark: chỉ tạo DataFrames trong bộ nhớ, không đọc/ghi HDFS hoặc Delta. Chạy khi cluster/driver đã idle; có thể trên môi trường Python/Spark tương đương khác. Không bỏ qua nếu fail.
```bash
cd ~/ClickFlow_Starter_Kit
SPARK_LOCAL_IP=127.0.0.1 python -m unittest discover -s tests -p test_ana12_fast_v2.py -v
python -m unittest discover -s tests -p 'test_etl12b*.py' -v
python -m unittest discover -s tests -p test_etl1314_replay.py -v
python - <<'PYDAG'
from airflow.models import DagBag
bag = DagBag(dag_folder="orchestration/dags/clickflow_master_dag.py",
             include_examples=False, safe_mode=False)
assert not bag.import_errors, bag.import_errors
dag = bag.dags["clickflow_master_dag"]
assert len(dag.tasks) == 9
assert dag.max_active_runs == 1
assert "fast_ana12" in dag.params
assert dag.params["fast_ana12"] is False
print("ANA12_V2_DAG_PARSE_PASS")
PYDAG
```
Nếu fixture fail vì dependencies, dùng venv đúng của Spark ở master và kiểm tra Java/PySpark. Nếu fail logic: STOP; không trigger production. Các test local không thay thế benchmark end-to-end.

## 3. Kiểm tra DAG được triển khai

```bash
DAG_DIR="$(airflow config get-value core dags_folder)"
echo "$DAG_DIR"
ls -l "$DAG_DIR/clickflow_master_dag.py"
readlink -f "$DAG_DIR/clickflow_master_dag.py"
readlink -f "$PWD/orchestration/dags/clickflow_master_dag.py"
```
Nếu cùng file/trỏ cùng repo: không cần copy. Nếu là bản copy riêng được xác minh đúng DAG production này, sao lưu ngoài dags folder rồi cập nhật một file:
```bash
mkdir -p ~/ana12_v2_kit/backup
cp -L "$DAG_DIR/clickflow_master_dag.py" ~/ana12_v2_kit/backup/clickflow_master_dag.py
cp orchestration/dags/clickflow_master_dag.py "$DAG_DIR/clickflow_master_dag.py"
```
Nếu path khác repo/different deployment hoặc gặp conflict: STOP. Đợi scheduler parse; kiểm tra Airflow UI params có fast_ana12 (default false). Không restart cluster.

## 4. Chạy đúng một route

Check DAG run trạng thái của ngày 26 và marker:
```bash
airflow dags list-runs -d clickflow_master_dag
hdfs dfs -test -e /lakehouse/staging/_phase3_cosmetics_v2/done/feb_incremental_26.json \
 && echo SILVER_READY || echo SILVER_NOT_DONE
cat runtime/etl10_release_through.txt
```
### A. Ngày 26 chưa BUSINESS PASS

Chỉ sau khi run cũ terminal, writer lock free, không còn queued duplicates, gate vẫn là 2020-02-26:
```bash
airflow dags trigger clickflow_master_dag \
 --conf '{"day":"2020-02-26","exclusive_window":true,"run_ml":false,"fast_ana12":true}'
```
Nếu done marker có sẵn, discovery/ingest reuse route, không ingest lại; nếu pointer đã ở target, business skip stage và audit/verify lại như logic cũ. Nếu chưa publish, V2 dựng lại route và coverage-only sessions, ghi pairs/products trước sessions; partial writes được xử lý lại theo key. Không xóa Delta files, Gold snapshot hoặc manifest.

### B. Ngày 26 đã BUSINESS PASS

Chỉ khi business task success, route marker và pointer đã xác nhận đúng, và nhóm phê duyệt ngày 27:
```bash
printf '2020-02-27\n' > runtime/.etl10_release.tmp
mv runtime/.etl10_release.tmp runtime/etl10_release_through.txt
airflow dags trigger clickflow_master_dag \
 --conf '{"day":"2020-02-27","exclusive_window":true,"run_ml":false,"fast_ana12":true}'
```
Không trigger lại ngày 26 nếu đã success. Không tự động mở REPLAY; gate hiện tại phải do người phụ trách xác nhận.

## 5. Theo dõi

Airflow business task sẽ stream stdout/stderr qua logger. Lấy run ID mới chính xác:
```bash
airflow dags list-runs -d clickflow_master_dag
yarn application -list -appStates ACCEPTED,RUNNING
```
Trên master thay RUN_ID bằng run mới, đúng đường dẫn log:
```bash
RUN_ID='manual__...'
tail -f "$HOME/airflow-clickflow-resume/logs/dag_id=clickflow_master_dag/run_id=$RUN_ID/task_id=session_gold_validate_publish/attempt=1.log"
```
Nếu chỉ cần mốc nghiệp vụ:
```bash
grep -E 'ETL12B_ANA12_MODE|ANA12_FAST_|ETL12B_GOLD_AUDIT|ETL12B_BUSINESS_PASS' \
 "$HOME/airflow-clickflow-resume/logs/dag_id=clickflow_master_dag/run_id=$RUN_ID/task_id=session_gold_validate_publish/attempt=1.log"
```
Mốc cần thấy: FAST_V2, FAST_SCOPED, 3 MERGE_START/DONE, SESSION_PASS, 6 GOLD_START/DONE, GOLD_AUDIT, BUSINESS_PASS. Nếu already published, ANA12_SKIP thay cho các markers build.
Xác nhận cuối:
```bash
airflow tasks state clickflow_master_dag session_gold_validate_publish "$RUN_ID"
```
Chỉ task success + BUSINESS_PASS (hay recovery skip với audit PASS) mới chứng minh business complete. run_ml=false là business only, không phải full end-to-end ML pass.

## 6. Rollback / quyết định an toàn
- Nếu V2 lỗi: chờ run terminal và mọi writer thoát. Không xóa dữ liệu, không sửa manifest, không quay pointer thủ công.
- Có thể chạy lại cùng route với fast_ana12:false, giữ release đúng ngày: path legacy và cơ chế recovery cũ. Không chạy song song.
- Nếu cần gỡ patch, chỉ khi không writer, không có thay đổi mới đè patch:
```bash
git apply -R --check ~/ana12_v2_kit/ANA12_Fast_Incremental_V2.patch
git apply -R ~/ana12_v2_kit/ANA12_Fast_Incremental_V2.patch
```
Khôi phục bản DAG copy đã backup nếu đã copy riêng, và parse lại. Không reverse patch khi job đang chạy.

## Thiết kế và giới hạn
- Scope all route batch IDs, không chỉ anchor; coverage-only session keys lấy từ biên session hiện hữu và 30-minute policy. Đọc toàn bộ sự kiện của những session/product được ảnh hưởng để giữ strict ordering và metadata last-known.
- Duy trì full batch readiness, route validation, cross-history check duplicate route event IDs, affected history shrink guard, session/product reconciliation, full count eligible reconciliation. Historical event integrity ngoài route được tin cậy từ previous published/audited baseline, không tái chạy full global validation; chỉ bật khi baseline tin cậy.
- Gold vẫn gồm 6 snapshot đầy đủ. Chuyển duplicate pre-write key/funnel scans sang post-write audit (unpublished snapshot), schema checks trước write; publish pointer/version/check views/manifest vẫn giữ nguyên.
- Runtime guard định vị Delta cache trong cùng business application, không dùng chung giữa runs. Không đổi Delta MERGE logic vật lý: có thể vẫn ghi lại nhiều files.
- Test trên master: marker recovery, baseline parity, idempotent rerun (chỉ trên fixture/isolated staging, không trigger production trùng). Chưa có bằng chứng benchmark production.
