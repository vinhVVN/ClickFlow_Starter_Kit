# ClickFlow – Phase 3 Fast Resume (v2)
Patch only for the Phase 3 Airflow 5-month v2 kit. No new Airflow DAG, raw upload,
schema, descriptor, chunk identity, partition layout, contract, or reset.
Use after active Spark writer has stopped; never overlap with an existing application.

## Changes
- Resume skips batch IDs already committed SILVER_READY/PUBLISHED after immutable
  manifest verification. Incomplete/partially committed batches keep original strict
  ETL06/09 checks and MERGE recovery. No rewrite of existing successful events.
- Fresh group: parse/validate compressed staged data (SHA256, physical chunk,
  namespace, event ID, per-batch count and uniqueness), global event-ID insert-only
  MERGE, per-batch count checks before advancing manifest. DQ rules unchanged;
  metrics calculated together, output counts/uniqueness reconciled together,
  actual DQ metric values checked. Full before/after payload comparisons for newly
  written groups are removed; strict recovery retains them. Final exact-ID
  reconciliation in audit_cosmetics.py is unchanged and must still be run.
- No .show() or full duplicate DQ verification for the fresh group. Coverage update
  once at end of route; original retry path may update verified prefix as before.
- 12 shuffle partitions for this Spark application (previously 24). AQE is enabled.
  Keep max 12 chunks/group, up to 600k rows, for the 1 GiB executor lab.
- Upload stage unchanged: phase3_cosmetics.py reuses existing CSV and chunk paths,
  with SHA verification/inventory creation once if raw preloaded. It needs local CSV
  for any unstaged month. Do NOT upload a second copy or delete HDFS files.

## Deploy on cf-worker2 only, when no writer is active
    cd ~/ClickFlow_Starter_Kit
    mkdir -p runtime
    cp pipelines/silver_events/run_range.py runtime/run_range_before_fast.py
    unzip -o ~/ClickFlow_Phase3_Fast_Resume.zip -d .
    python -m py_compile pipelines/silver_events/run_range.py
Use the same historical Airflow run, retry/clear ONLY the failed bronze_to_silver
task, not preceding successful tasks. A paused DAG prevents future scheduling,
but does not stop running Spark. Do not patch a currently executing job. Confirm
no driver/other writer before retry. Never clear entire DAG or delete rows/markers.
If necessary restore original script once all writers stop:
    cp runtime/run_range_before_fast.py pipelines/silver_events/run_range.py

Logs: FAST_RESUME (skip/pending counts), FAST_GROUP_START (fresh/strict-retry),
RANGE_GROUP (elapsed + rows), SOURCE_PROGRESS, RANGE_PASS. Historical final audit
must pass before announcing the full historical dataset. Hand off verified
coverage_start/complete_through from silver.source_progress early to TV3/TV4.
Incremental/replay plan and ML source_id need no changes in this patch.

Authoring test: Python syntax compile; reviewed against existing v2 run_range,
run_day, Bronze/Silver helpers and contracts. No local PySpark/Delta or live
cluster available, so actual performance/cluster correctness is not measured.
