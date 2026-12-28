"""ETL14 → ETL07/08/09: only committed Kafka Bronze; no file-to-Bronze fallback."""
import json
import os
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from common.bronze import assert_contract, require
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from orchestration.discover_batch import REPLAY, REPLAY_COUNT, load_context, same_route
from orchestration.replay_route import check_ack, check_bronze, expected_scope, pending_batches
from run_range import (EVENTS, MANIFEST, FACT, PROGRESS, QUARANTINE, METRICS, READY,
                       load_range, reuse_bronze, resume_silver, route_totals, scope,
                       update_progress, assert_target)
from clean_events import proven_interval

def verified_receipts(cfg, ctx):
    from orchestration import phase3_cosmetics as phase3
    ready, _, _, _ = phase3.paths(phase3.root_uri())
    base = ready.rsplit("/", 1)[0] + "/replay"
    target = expected_scope(cfg)
    for name, check in (("producer_ack", check_ack), ("bronze_ready", check_bronze)):
        stored = phase3.read_json(base + "/" + name + ".json")
        require(stored.get("route") == ctx["marker"], "Replay receipt route mismatch")
        check(stored["report"], target)


def coverage(spark):
    from pyspark.sql import functions as F
    rows = spark.table(PROGRESS).where("source_id='cosmetics'").select(
        F.date_format("coverage_start", "yyyy-MM-dd HH:mm:ss"),
        F.date_format("complete_through", "yyyy-MM-dd HH:mm:ss")).take(2)
    require(len(rows) == 1 and rows[0][0] == "2019-10-01 00:00:00"
            and rows[0][1] in ("2020-02-28 00:00:00", "2020-03-01 00:00:00"),
            "Replay cannot jump coverage or replace another snapshot")
    return [v[:10] for v in rows[0]]


def reconcile(spark, marker, totals):
    from pyspark.sql import functions as F
    bids = list(marker["batches"])
    lo, hi = marker["range"]
    # Ensure output is the exact partition of Kafka Bronze event IDs, not
    # just matching totals. This also covers batches skipped on retry.
    bronze = scope(spark, EVENTS, bids).select("batch_id", "event_id")
    valid = scope(spark, FACT, bids).select("batch_id", "event_id")
    rejected = scope(spark, QUARANTINE, bids).select("batch_id", "event_id")
    output = valid.unionByName(rejected)
    require(bronze.count() == bronze.select("event_id").distinct().count() == REPLAY_COUNT
            and valid.count() == totals["valid"] and rejected.count() == totals["rejected"]
            and not bronze.exceptAll(output).take(1) and not output.exceptAll(bronze).take(1),
            "Replay Bronze/Silver/quarantine ID reconciliation failed")
    for table in (MANIFEST, FACT):
        outside = spark.table(table).where(
            (F.col("source_id") == "cosmetics") & (F.col("event_date") >= lo)
            & (F.col("event_date") <= hi) & (F.col("batch_id").isNull() | ~F.col("batch_id").isin(*bids)))
        require(not outside.take(1), "Unapproved replay batch in " + table)


def main():
    args = cli_args(__doc__)
    cfg = load_config(args.config)
    require(cfg["mode"] == "cluster", "Replay requires cluster config")
    ctx = load_context(REPLAY)
    require(ctx is not None and args.batch_id == ctx["marker"]["anchor"], "Replay not approved")
    expected = json.loads(os.environ["CLICKFLOW_ETL12B_CONTEXT"])
    same_route(expected, ctx)
    verified_receipts(cfg, ctx)  # verify durable evidence before creating a Spark application
    marker = ctx["marker"]
    spark = get_spark(cfg, "clickflow-replay-to-silver")
    try:
        spark.sparkContext.setLogLevel("WARN")
        require(spark.sparkContext.master == "yarn", "Expected YARN")
        assert_contract(spark, cfg)
        schemas = json.loads((ROOT / "contracts/tables.json").read_text())["tables"]
        for table in (FACT, PROGRESS, QUARANTINE, METRICS):
            assert_target(spark, cfg, table, schemas[table])
        stage, ds = load_range(spark, cfg, args.batch_id)
        require(stage["source_id"] == "cosmetics" and stage["mode"] == "replay"
                and stage["range"] == marker["range"] and stage["source_file_id"] == marker["source_file_id"]
                and stage["selected_records"] == REPLAY_COUNT
                and {d["batch_id"]: d["record_count"] for d in ds} == marker["batches"]
                and {d["event_date"] for d in ds} == set(marker["range"]), "Replay inventory mismatch")
        rows = [r.asDict() for r in scope(spark, MANIFEST, list(marker["batches"])).collect()]
        pending = pending_batches(ds, rows)
        before = coverage(spark)
        require(not pending or before[-1] == "2020-02-28", "Coverage advanced before Silver commit")
        inserted = 0
        spark.conf.set("spark.sql.shuffle.partitions", "12")
        if pending:
            # Strict retry only. Never call bulk_bronze, never re-read raw rows from staging.
            reuse_bronze(spark, pending, stage["logical_records"])
            result = resume_silver(spark, pending, fresh=False, merge_partitions=24)
            inserted = result["fact_inserted"]
        totals = route_totals(spark, ds)
        require(totals["input"] == REPLAY_COUNT, "Replay count mismatch")
        reconcile(spark, marker, totals)
        interval, mode, _ = proven_interval(spark, cfg, args.batch_id)
        require(interval == (date(2020, 2, 28), date(2020, 3, 1)) and mode == "replay",
                "Full two-day replay coverage not proven")
        same_route(expected, load_context(REPLAY))
        print("SOURCE_PROGRESS " + json.dumps(update_progress(spark, cfg, args.batch_id)), flush=True)
        after = coverage(spark)
        require(after == ["2019-10-01", "2020-03-01"], "Replay coverage not complete")
        print("REPLAY_SILVER_RESULT " + json.dumps({**totals, "range": marker["range"],
              "fact_inserted": inserted, "coverage": after,
              "spark_app_id": spark.sparkContext.applicationId}), flush=True)
        print("REPLAY_SILVER_PASS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
