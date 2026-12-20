# ClickFlow TV2 — Phase 3A (ETL10 + first part of ETL11/12)
Code based on the GitHub main tree inspected 20/12/2026, tree 7340a5afdede5287ad427d3d9cd73f77b7c0d2e8.
Additive files; only common/silver_clean.py is an existing file (change bound from 7 to 12 batch IDs). Back it up and inspect diff before replacing.
Requires existing working ETL05–09 code including pipelines/silver_events/run_day.py and current cluster config. No installation or reset script.

## Design
- Keep original CSV identity, 50k chunk sizing, source keys, contract, immutable registration descriptors, all previous data.
- Prepare a disjoint bounded route with original ETL05/06 local staging and verification; upload only absent source/chunks. Never overwrite HDFS data. Exact compressed SHA checked distributed by Spark before ingestion; existing HDFS raw CSV is checked by size, not read back for hash.
- 12 chunks/group (max 600k records): one manifest registration MERGE and one Bronze MERGE per group; reuse cleaning, quarantine, metrics, Silver MERGE and coverage checks from run_day.run_silver. One Spark application per range. No assumed speedup.
- Ready queue: HDFS _ready_ranges / _completed_ranges. The latter is an operational marker, not a Gold publish state. Retry is safe through Delta manifest/event ID. Only one writer, use the same worker and runner; never run older Bronze/replay jobs concurrently.
- Airflow example is a real scheduled two-task TV2 ingestion DAG (paused initially); it is not yet the final cross-owner DAG. Source plan picks the next approved local CSV route, queue runner processes earliest pending range. Configure actual Airflow execution environment before enabling.
- Replay route is not queued as batch. Kafka & final publish/ML integration are subsequent work and not included here.

## First run: on cf-worker2 repo root, with existing active Spark environment
```bash
set -o pipefail
export CLICKFLOW_DRIVER_HOST="$(tailscale ip -4)"
mkdir -p results/phase3 runtime
RAW="$PWD/runtime/etl07_real_pilot_20261219T103304Z/lakehouse/source/cosmetics/2019-Nov.csv"
python -m ingestion.prepare_range --input "$RAW" --source-id cosmetics \
 --from-date 2019-11-02 --to-date 2019-11-07 --mode historical \
 --exclude-invalid-time \
 --expected-sha256 25b03eea9020a64f97659a4cbce9d801ca81872910ce72348bfa607817539755 \
 --expected-records 4635837 2>&1 | tee results/phase3/prepare_nov02_07.log
python -m orchestration.run_next_range 2>&1 | tee results/phase3/range_nov02_07.log
```
Prior Nov 1 route must have included any unknown-time records exactly once; the remaining routes exclude them. Verify monthly final reconciliation against raw count. No new raw upload because Nov CSV already exists on HDFS.
Do not mix the old day route with any new overlapping date routes. Do not run the new range before verify/transfer passes.
Expected RANGE_PREPARED, RANGE_START, RANGE_GROUP, RANGE_RESULT, RANGE_PASS and RANGE_QUEUE_COMPLETE only after real success. For first route, compare final coverage to Nov 8 exclusive (no gap). Actual counts are not known in advance.
If interrupted, rerun same queue runner. Existing source/chunks/Delta data are retained. If existing remote bytes conflict, stop and inspect; do not delete/reset.

## Airflow (after first range passes)
Copy configs/phase3_routes.example.json to runtime/phase3_routes.json only if route 02–07 passed and 08–29 is not already staged under another mapping.
Nov 30 reserved for Kafka replay; no historical/incremental duplicate.
Set CF_PREPARE_RUNNER, CF_RANGE_RUNNER in actual scheduler/task process environment to commands executing in the repo on cf-worker2, with Spark Python, Hadoop conf, and CLICKFLOW_DRIVER_HOST.
Deploy orchestration/dags/clickflow_silver_dag.py to actual Airflow DAG folder; inspect import errors and one manual run before unpausing. No open Internet ports or secret copying.
For final DAG ETL12 integrate owner-provided build_sessions, build_gold_analytics, features/predict and validated publication only after these entrypoints are implemented. Do not publish incomplete Gold.

## Validation status of this kit
Python compilation passed. Pure-Python fixture ETL05 staging stable IDs and SHA, ETL06 descriptor construction, and ETL09 contiguous coverage tested (3 cosmetics records, two chunks). Spark/YARN/Delta and Airflow execution not tested in this workspace (no PySpark/Airflow/HDFS). Must validate on group's cluster. No claims of performance or completion.
