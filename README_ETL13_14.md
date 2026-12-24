# ClickFlow ETL13–14 — Kafka Replay và Structured Streaming (24/12/2026)

## Phạm vi
WBS: ETL13 Producer/Consumer, ack + offset + duplicate rule (DEV); ETL14 Structured Streaming → Bronze Delta on HDFS, restart with checkpoint + idempotence (cluster). Existing producer/consumer on GitHub are TODO. Patch replaces those stubs, adds replay_common.py and 7 pure Python tests. No changes to Airflow, historical, incremental, schema, configs, session, Gold or ML.

Data state: Historical 19,962,564 valid; Incremental 25/02 157,952 valid; cumulative 20,120,516; 299,238 remaining Incremental 26–27/02; 273,086 Replay 28–29/02. Preserve both reservations. ETL10 DAG paused/HOLD as previously instructed. Do not run production scope now.

## Install on Master (already configured)
Copy ZIP to Master, unzip, in ~/ClickFlow_Starter_Kit:
```bash
git apply --check ETL13_14_replay.patch
git apply ETL13_14_replay.patch
python -m unittest discover -s tests -p test_etl1314_replay.py -v
```
If check fails, stop and compare files. No git pull, no overwrite participant code. 7/7 pure Python tests passed on copy of current GitHub. No Kafka/Spark/HDFS integration test was possible in assistant workspace.

## DEV on real broker + YARN + HDFS
Restore shell as used by ETL10, make sure no large concurrent YARN job:
```bash
source ~/.bashrc
source /opt/bigdata/venv/bin/activate
cd ~/ClickFlow_Starter_Kit
source ~/clickflow_env.sh
export CLICKFLOW_DRIVER_HOST=100.102.28.29
python -c 'import confluent_kafka; print(confluent_kafka.__version__)'
```
If missing, install only Python client in current venv: `python -m pip install confluent-kafka`. Requires broker reachable at configured cf-master:9092 and topic creation permission. Spark connector via existing submit.py --kafka uses spark-sql-kafka-0-10_2.12:3.5.7; Maven resolution can be slow, contact TV1 if artifacts unavailable. No new broker install, do not change a working cluster to fix a client issue.

A unique DEV ID gives a new synthetic namespace, Kafka topic with 3 partitions (single broker RF=1), Delta path and checkpoint. Save the same ID for both runs. DO NOT use feb_replay.
```bash
DEV="dev_$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p results/etl1314
set -o pipefail
python streaming/producer.py --config configs/cluster.yaml --batch-id "$DEV" --phase first \
  2>&1 | tee results/etl1314/producer_first.log
python scripts/submit.py cluster --kafka streaming/consumer.py --batch-id "$DEV" \
  2>&1 | tee results/etl1314/consumer_first.log
```
Only continue if producer ACK 5/5 and ETL14_RESULT first input=5, before=0, inserted=4, after=4, unique=4. ETL14_PASS means processing/reconciliation finished; DEV can deliberately be partial of six fixtures. Check return code/pipeline if error. Duplicate record is intentional. Same $DEV for restart; do not delete checkpoint or create new topic:
```bash
python streaming/producer.py --config configs/cluster.yaml --batch-id "$DEV" --phase second \
  2>&1 | tee results/etl1314/producer_second.log
python scripts/submit.py cluster --kafka streaming/consumer.py --batch-id "$DEV" \
  2>&1 | tee results/etl1314/consumer_second.log
```
Expected ACK=3; consumer input=3, before=4, inserted=2, after=6, unique=6. Verify offsets resume at previous end (Kafka end offsets exclusive), not earliest. This demonstrates clean stop/restart and duplicate at distinct offset, not an injected crash.

All test data synthetic; production table names stay untouched. Target hdfs://cf-master:9000/lakehouse/_etl1314_dev/$DEV/bronze_events; checkpoint sibling /checkpoint; quarantine sibling /technical_quarantine. DEV uses two shuffle partitions, but YARN submission uses existing three-executor resource config; run in quiet window to avoid contention with TV3/TV4.

## Implementation notes
Producer keys by source/user/session (partition ordering only), preserves IDs, waits for ACK per record; Kafka producer idempotence cannot deduplicate a deliberate resend with new offsets. Consumer from_json -> verifies exact payload against staged (production) or synthetic expected rows (DEV), technical quarantine invalid payload and fail closed, dropDuplicates(event_id), MERGE insert-only, final count and payload reconciliation. availableNow exits after available data, uses persistent checkpoint; checkpoint and idempotent sink handle resume. No code advances Silver, source_progress, Gold, features or predictions. No checkpoint reset.

## Actual demo later — not authorized now
Production route feb_replay is blocked unless runtime/etl14_replay_release.txt explicitly contains RELEASE_FEB_REPLAY AND historical+incremental coverage audit marker scope=incremental PASS after 27/02. Production topic is dedicated clickflow.customer_events.replay.feb2020, avoiding existing broker topic history. Producer reads already staged gzip chunks from HDFS, validates SHA256 and row identities. Consumer validates registration/immutable data, merges verified messages to real bronze.events, verifies exactly 273,086 distinct rows and marks only replay manifests BRONZE_READY. Uses 100,000 max offsets per trigger as proposed demo setting; tune if resource tests require. No Silver or coverage advancement. Actual deploy has not been tested; before releasing production, confirm DEV PASS, correct isolation and no concurrent writers/readers relying on historical snapshot; agree on Silver-only bridge because run_range.py explicitly rejects replay. Do not bypass guard or replay via historical/incremental route. Production Replay and end-to-end integration remain pending until approved and verified.

## Evidence
Capture 1: producer ACK/offset log (both phases).
Capture 2: consumer result + checkpoint offset progression (first and restart); show 5→4 and 3→2 insert, final 6 unique.
Optional screenshot Spark UI/History for streaming application. No need to photograph installation or all commands. Keep log files for WBS; no claim demo actual 273,086 processed.
