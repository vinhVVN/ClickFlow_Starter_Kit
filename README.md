# ClickFlow ETL12-B — Kafka Replay integration

25/12/2026. Base: `integration/etl12-b`, commit `9476176b0320d39ebf36521225d83c564e6d7215`.
Patch is a candidate; no production deployment, no data processing, no release of reserved events. Do not run commands in `~/ClickFlow_Starter_Kit` or copy to active Airflow DAGs while TV3/TV4 are working.

## Apply only in candidate checkout on cf-master

Copy ETL12B_replay.patch from this zip to ~/ClickFlow_ETL12. Check:
```bash
cd ~/ClickFlow_ETL12
git rev-parse --short HEAD
git status --short
git apply --check ETL12B_replay.patch && git apply ETL12B_replay.patch
```
If patch check fails or existing edits conflict, stop rather than reset/pull/overwrite. Reconcile latest TV3/TV4 commits separately.

## Offline verification

Existing virtualenv on master:
```bash
source /opt/bigdata/venv/bin/activate
python -m unittest discover -s tests -p 'test_etl12b*.py' -v
python -m unittest discover -s tests -p test_etl1314_replay.py -v
python - <<'PY'
from airflow.models import DagBag
bag = DagBag(dag_folder="orchestration/dags/clickflow_master_dag.py",
             include_examples=False, safe_mode=False)
assert not bag.import_errors, bag.import_errors
dag = bag.dags["clickflow_master_dag"]
assert len(dag.tasks) == 9
assert dag.get_task("session_gold_validate_publish").upstream_task_ids == {
    "bronze_to_silver", "replay_bronze_to_silver"}
assert dag.get_task("session_gold_validate_publish").trigger_rule == "none_failed_min_one_success"
assert dag.max_active_runs == 1
print("ETL12B_REPLAY_DAG_PARSE_PASS")
print("Tasks:", dag.task_ids)
PY
```
Check replay release without touching HDFS:
```bash
G=runtime/etl14_replay_release.txt
if [ ! -e "$G" ] || [ "$(cat "$G")" = HOLD ]; then
  python -m orchestration.etl12b_runner discover --day REPLAY
else
  echo "STOP: candidate Replay gate is not HOLD"
fi
P="$HOME/ClickFlow_Starter_Kit/runtime/etl14_replay_release.txt"
if [ -f "$P" ]; then cat "$P"; else echo "Production gate missing: HOLD"; fi
```
Expected: ETL12B_DISCOVER null. Production gate must be missing/HOLD. If it differs, report and do not trigger any DAG.

## Design and safety

* Same DAG ID. Manual, paused on creation, max_active_runs=1, max_active_tasks=1, existing clickflow_writer pool. Default params HOLD / exclusive_window=false / run_ml=false.
* Incremental days 26/27 use the existing fast-resume path, with recovery of interrupted day-27 audit. Historical never runs again.
* Replay has explicit separate selection REPLAY, production gate and both audits, requires all three incremental done markers, fixed 28–29 Feb reservation (273086). Producer preflight also checks Gold day-27 pointer and coverage before sending.
* Kafka producer and consumer are reused unchanged. Producer uses original source IDs from staged gzip; no new CSV upload. Structured Streaming writes existing production Bronze using MERGE and same checkpoint. Receipt state prevents resubmit after ACK/consumer completion. Failure before receipt can cause resend; consumer dedup by event_id is required. Do not delete/reset topic, checkpoint, tables or markers.
* New replay_to_silver.py calls only reuse_bronze / resume_silver, no bulk_bronze. Requires verified Kafka receipts and immutable manifests; advances source_progress only when both replay days reconcile. Exclusive end = 2020-03-01.
* Gold and optional active-model prediction use existing TV3/TV4 contracts. No retraining. Gold validation also checks full 5-month Silver + quarantine total = 20692840 after replay.
* Local lock and Airflow pool coordinate only jobs that honor them. Manually running writers on other machines are not blocked. Agree on a window in which no TV3/TV4 writer or old incremental DAG is active; do not assume YARN alone detects every writer.

## Later deployment / demo — not part of today's installation

Only after all team code and runtime config are reconciled, TV3/TV4 stop shared-table writes, and old incremental writer is paused: deploy candidate to the single authoritative production checkout and DAG directory (do not keep two schedulers). Keep release HOLD first; run a HOLD-only check if desired. Ensure Kafka up and Spark Kafka connector deps available. Use day 26 then 27 as separate master DAG runs with corresponding incremental approval; verify business pointer and views after each, plus incremental audit PASS after 27. If ML is enabled, TV4 must have migrated the schema and activated a compatible model.

Replay remains HOLD until the agreed demo window. At that time use the existing production release mechanism and select day=REPLAY, exclusive_window=true, run_ml only if authorized. Do NOT release now. Kafka producer sends all 273086 reserved records in a single route; it is batch-bounded historical log replay, not a real internet feed. Processing takes time; do not promise live end-to-end in a few minutes. For the demo, keep a recording of a separate dev stream if desired, preserve all real Replay data until the agreed window. If actual full Replay is not run, label this feature as prepared, not production PASS.

Success in the eventual controlled run:
ETL13_ACK sent=acked=273086; ETL14_RESULT after=unique=273086 manifest_committed=true plus ETL14_PASS; REPLAY_SILVER_RESULT input=valid+rejected=273086 coverage=[2019-10-01,2020-03-01] plus REPLAY_SILVER_PASS; ETL12B_BUSINESS_PASS; optional ETL12B_ML_PASS. The production total is reconciled, not assumed zero quarantine. Reruns reuse receipts/done marker; look for REPLAY_PRODUCER_ALREADY_ACKED, REPLAY_BRONZE_ALREADY_READY, REPLAY_SILVER_ALREADY_READY. No replay of historical.

## Verification performed when preparing ZIP
* Exact branch reference patch apply check: PASS.
* ETL12-B tests: 24/24 PASS (11 original, 13 new).
* Earlier ETL13/14 offline tests: 7/7 PASS.
* Python compile and missing local release gate (ETL12B_DISCOVER null): PASS.
* Airflow runtime/DAG parse, Spark, Kafka and production end-to-end NOT executed in this workspace. No production release, no GitHub push. User must validate DagBag in master candidate only.

## Report evidence
Today: unit-test log and DAG parse for internal WBS evidence only; no need to screenshot every command. After actual consolidated pipeline is approved/deployed: one Airflow Graph screenshot showing both branches; on actual demo one producer/consumer result (ACK, offsets/dedup), one Airflow completed run and one dashboard updated from published Gold. Capture actual results only.
