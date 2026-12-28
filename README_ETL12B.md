# ClickFlow ETL12-B — integration candidate (2026-12-25)

Base pinned to the merge observed by TV2:
- main: 9c83f916c4905ed7b7cbf8f90878fefa64244b4b
- TV3: a82115b55913dd358e7f32c7d20f2d9d6ee2357a
- TV4: 2ce3f1136bb88d7f3fd67ea6cd600aaa53000ec9

**Do not deploy/run on production yet.** Apply only in ~/ClickFlow_ETL12,
branch integration/etl12-b. This is a manual, initially paused DAG
candidate for the next incremental day. No automatic release, training,
schema migration, Historical rewrite, Replay consumption, or DAG install.
The operator must later stop the independent writer jobs, pause the old
incremental DAG, confirm the shared pool clickflow_writer has one slot,
verify both members' final commits, schema, active model and actual
source_progress/manifest/pointer. A pool/lock cannot prevent uncoordinated
manual jobs on other hosts. The final code must be deployed into the
actual project root with its existing runtime/phase3.env and release file,
not copied from the integration worktree into the active DAG folder today.

## Apply and test offline

From the integration worktree, not the production tree:

    git status -sb
    git apply --check /path/to/ETL12B.patch
    git apply /path/to/ETL12B.patch
    python -m unittest discover -s tests -p test_etl12b_integration.py -v

Optionally parse the candidate file without installing it in Airflow:

    python - <<'PY'
    from airflow.models import DagBag
    bag = DagBag(dag_folder="orchestration/dags/clickflow_master_dag.py",
                 include_examples=False, safe_mode=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags["clickflow_master_dag"]
    print("ETL12B_DAG_PARSE_PASS", dag.dag_id, dag.task_ids)
    PY

No airflow dags test/tasks test/trigger at this stage.

## Design

- discover_batch.py reads the existing historical audit and immutable
  ready/done route markers only when an exact date is approved. Scope:
  26 or 27 February; 25 already processed. Replay 28–29 is excluded.
- etl12b_runner.py uses the existing phase3 lock and guarded incremental
  entrypoint; skips ingest when that same route has already completed.
  It never directly invokes unrestricted phase3 run. One Spark app for
  ANA12 + Gold validation + publication, and one optional Spark app
  for the TV4 feature build and inference, reducing extra job startup.
- validate_publish.py checks route manifests, coverage, fact/quarantine
  reconciliation and six business snapshots, and requires the previous
  business pointer to belong to the preceding incremental day. It
  checks source versions before switching a single pointer, verifies
  the views, then marks only the route's manifests PUBLISHED.
  A retry when the same run is already published does not rebuild its
  immutable business snapshot. If an error follows the pointer commit,
  retry validates and finishes; it does not roll the pointer back.
- ML runs only if explicitly authorized; checks the feature column order
  and an ACTIVE model prior to calling TV4's production jobs. TV4's writer
  checks exact types before writing. No model training or activation.
  ML failure does not revert the published business snapshot.
- DAG: manual, paused, one active run/task, existing writer pool,
  HOLD default, run_ml=false default. On HOLD/absence of approval
  the short circuit skips downstream. The exclusive_window parameter
  is an operator assertion, not a distributed lock.
- New writes require an exclusive writer window. No live replay branch,
  steady-state scheduling, end-to-end cluster acceptance or ETL16
  pipeline_health table writes are included in this candidate.
- This is a course-project candidate: 11 pure control-flow unit tests
  passed, syntax compile passed, patch checked against actual placeholder
  files. Airflow/Spark/Delta production execution has not been tested
  here. Do not infer production PASS from offline tests. The Gold
  snapshot validation and feature/prediction verification need a real
  cluster test. Model/data/schema may still change in TV3/TV4 final commits.
