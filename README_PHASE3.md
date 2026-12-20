# ClickFlow – Giai đoạn 3, Airflow Historical + Incremental (v2)

## Phạm vi
- Dữ liệu Cosmetics 5 file CSV: 2019-Oct, 2019-Nov, 2019-Dec, 2020-Jan, 2020-Feb.
- Không thay contract, table, host, Spark 3.5.7/Delta đang chạy. Giữ đúng bản code ETL05–09 từ repo đang hoạt động.
- Historical: Oct 1–31, Nov 2–30 (Nov 1 đã hoàn thành 119114, 3 batch), Dec 1–31, Jan 1–31, Feb 1–24. Historical audit yêu cầu coverage [2019-10-01, 2020-02-25).
- Incremental: Feb 25, 26, 27 mỗi lịch một route. Final audit yêu cầu coverage đến 2020-02-28 exclusive và historical+incremental+reserved replay = exact raw counts.
- Feb 28–29 staged on HDFS nhưng KHÔNG nạp vào Bronze/Silver bằng batch; dành Kafka replay (ETL13–14). Chưa triển khai Kafka và các job TV3/TV4/Gold publish trong ZIP này.
- Chỉ hai file đã có trong bộ 3A được cập nhật: common/silver_clean.py, pipelines/silver_events/run_range.py. Không có installer, không reset HDFS hoặc Delta. Bản mới không dùng DAG/queue của 3A. Nếu từng chạy 3A và có queue cũ, preflight dừng; không xóa queue/descriptor để sửa.
- Không chạy nhiều writer cùng lúc, kể cả job cũ hoặc Kafka. Dùng Airflow pool 1 slot + lock local trên cf-worker2. SQLite/SequentialExecutor/standalone chỉ phù hợp demo lab một máy, không phải cấu hình production.

## 1. Trên cf-worker2 (giữ môi trường Spark đã chạy)
```bash
cd ~/ClickFlow_Starter_Kit
mkdir -p data/cosmetics runtime results/phase3
cp common/silver_clean.py runtime/silver_clean_before_phase3_v2.py
unzip -o ~/ClickFlow_GiaiDoan3_Airflow_5Thang.zip -d .
ln -s "$PWD/runtime/etl07_real_pilot_20261219T103304Z/lakehouse/source/cosmetics/2019-Nov.csv" data/cosmetics/2019-Nov.csv
```
Chỉ dùng ln -s nếu file đích chưa tồn tại và file nguồn còn đúng. Trên Windows dùng scp bốn file còn thiếu vào data/cosmetics (không gửi lại Nov nếu đã có). Tên phải đúng.
```bash
ls -lh data/cosmetics/
df -h .
hdfs dfsadmin -report | grep -E 'DFS Remaining|Live datanodes'
yarn node -list
python -m unittest discover -s tests -p test_phase3_cosmetics.py -v
```

## 2. Ghi lại môi trường chạy Spark
Khi vẫn đang ở môi trường Spark đã dùng hôm trước:
```bash
{
  printf 'export CF_SPARK_PYTHON=%q\n' "$(command -v python)"
  for k in PATH SPARK_HOME HADOOP_HOME HADOOP_CONF_DIR YARN_CONF_DIR JAVA_HOME; do
    if [[ -v $k ]]; then printf 'export %s=%q\n' "$k" "${!k}"; fi
  done
} > runtime/phase3.env
python --version
```
Airflow dùng venv riêng. Nếu Python hiện tại không từ 3.8–3.12, chọn Python hỗ trợ (ưu tiên 3.10–3.12 đã có). Không nâng/hạ Python Spark chỉ để cài Airflow.
```bash
python -m venv ~/.venvs/clickflow-airflow
source ~/.venvs/clickflow-airflow/bin/activate
PY_MINOR="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
pip install "apache-airflow==2.10.5" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-${PY_MINOR}.txt"
airflow version
```
Nếu nhóm đã có Airflow đang chạy, phối hợp owner để dùng scheduler đó; không chạy hai DAG writer cùng lúc.
## 3. Airflow lab (cf-worker2)
```bash
export AIRFLOW_HOME="$HOME/airflow-clickflow"
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__WEBSERVER__WEB_SERVER_HOST=127.0.0.1
export AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8091
mkdir -p "$AIRFLOW_HOME/dags"
cp orchestration/dags/clickflow_cosmetics_dags.py "$AIRFLOW_HOME/dags/"
airflow db migrate
airflow pools set clickflow_writer 1 "Single ClickFlow Delta writer"
airflow variables set clickflow_phase3_runner "$PWD/orchestration/phase3_worker.sh"
airflow dags list-import-errors
airflow standalone
```
Keep terminal/service running. On Windows:
```powershell
ssh -N -L 8091:127.0.0.1:8091 clickflow@100.97.183.21
```
Open http://127.0.0.1:8091. Use standalone admin credentials locally; never screenshot the password. In UI unpause and trigger clickflow_cosmetics_historical once; leave incremental paused until historical audit PASS. CLI in another terminal with same env: airflow dags unpause clickflow_cosmetics_historical; airflow dags trigger clickflow_cosmetics_historical.
After history PASS unpause clickflow_cosmetics_incremental; it automatically processes next day once every 15 minutes (three routes in order). Long running tasks cannot overlap. When incremental audit PASS pause it; reserved replay stays untouched.

## 4. Design and recovery
stage_month.py reads raw CSV once for SHA256 and once for streaming parse (not 5 full parses); February gets all disjoint routes during one parsing pass. Gzip chunks retain exact previous identity and SHA bytes.
phase3_cosmetics.py transfers each raw CSV to HDFS once, reads back SHA256 once (integrity, not another upload), verifies local staging and transfers missing compressed chunks; immutable descriptors and manifests are never overwritten. Marker only published after transfer.
run_range.py groups <=12 chunks (up to 600000 rows), Spark on YARN with existing resources, verifies distributed compressed file hashes, one Bronze MERGE per group, reuses run_day.run_silver including DQ, source coverage. No assumed speedup, no new schema.
audit_cosmetics.py reconciles preserved Nov 1 and five months via event ID (valid and quarantine exact partition of Bronze), manifest rows, and exclusive coverage. Logs monthly counts. DONE markers written only after Spark returns success. Retry same Airflow failed task with preserved data; never reset database, delete HDFS directories/markers, or edit plan after staging. Partial writes of a group are safe to retry with the stable IDs. If mismatch, stop and inspect log.
Airflow does not store raw events or perform transformations; it starts the worker commands. February replay marker stays in HDFS ready but not in done.
When user changes dataset source, ML config still source_id=multi_category; TV4/leader must explicitly agree and adjust it. Sum raw bytes measured by preflight; five-month data may not meet original 5 GB requirement.

## 5. Acceptance evidence
Airflow Graph and task logs; actual Spark/YARN application ID and executor hosts; COSMETICS_AUDIT_PASS plus monthly counts & source_progress; one incremental scheduled run; final full vs incremental benchmark later.
TV3/TV4 read Silver via shared catalog, not CSV. Keep old WBS PASS separate from final all-month/replay completion.
Validation in authoring workspace: Python compile and shell syntax pass; 3 pure Python staging tests pass (leap month, identical IDs and compressed checksums compared to prior stage_source, legacy exclusion, reject off-month rows). No Spark/YARN/HDFS/Airflow running in authoring workspace. Actual cluster pass required.
