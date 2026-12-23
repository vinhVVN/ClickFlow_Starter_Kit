"""ANA12 session-only handoff to TV4, before business staging. Requires a single writer."""
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pyspark.sql import functions as F
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from pipelines.sessions.analytics_runtime import guard
from pipelines.sessions.build_sessions import SESSIONS, check_frame, check_ready_batches
from pipelines.sessions.reconstruct_sessions import prepare, require_empty, session_frame, validate

INPUTS = ("silver.fact_events", "silver.source_progress", "bronze.ingestion_manifest",
          "silver.quarantine_events")


def versions(spark, names):
    return {name: spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first().version
            for name in names}


def handoff(spark, config, trigger, expected_events, expected_batches):
    """Reconcile a complete zero-quarantine handoff before one atomic Delta MERGE."""
    if min(expected_events, expected_batches) <= 0:
        raise ValueError("Positive handoff totals required")
    tables = (*INPUTS, SESSIONS)
    guard(spark, trigger, config, tables)
    before = versions(spark, tables)
    print("TV3_BEFORE", json.dumps(before), flush=True)
    raw, progress, manifest, rejected = [spark.table(name) for name in INPUTS]
    if rejected.limit(1).count():
        raise ValueError("Expected zero quarantine rows")
    manifest = manifest.select("batch_id", "source_id", "record_count", "status", "event_date")
    n, distinct, records = manifest.agg(F.count("*"), F.countDistinct("batch_id"),
                                        F.sum("record_count")).first()
    if (n, distinct, records) != (expected_batches, expected_batches, expected_events):
        raise ValueError(f"Unexpected manifest totals: {n} rows, {distinct} batches, {records} records")
    require_empty(manifest.where("status IS NULL OR status NOT IN ('SILVER_READY','PUBLISHED') "
                                 "OR event_date IS NULL OR record_count IS NULL OR record_count < 1"),
                  "Manifest incomplete")
    if trigger == "latest_ready":
        trigger = manifest.orderBy(F.desc("event_date"), F.desc("batch_id")).first().batch_id
    if not manifest.where(F.col("batch_id") == trigger).limit(1).count():
        raise ValueError("Unknown trigger")
    events = prepare(raw.select("event_id", "source_id", "user_id", "user_session", "session_missing",
                                "user_key", "product_id", "product_key", "event_time", "event_type",
                                "event_date", "batch_id")).persist()
    frames = [events]
    try:
        validate(events, progress)
        check_ready_batches(events, progress, manifest)
        require_empty(progress.where("coverage_start IS NULL OR complete_through IS NULL"),
                      "Null source coverage")
        counts = events.groupBy("source_id", "batch_id").count()
        require_empty(manifest.select("source_id", "batch_id", "record_count").exceptAll(counts),
                      "Manifest differs from Silver per batch")
        total, eligible = events.agg(F.count("*"), F.count("session_key")).first()
        if total != expected_events or not eligible:
            raise ValueError(f"Unexpected Silver totals: {total} events, {eligible} eligible")
        fresh = session_frame(events.where("NOT missing"), progress, trigger).persist()
        frames.append(fresh)
        old = spark.table(SESSIONS)
        for frame in (old, fresh):
            check_frame(spark, SESSIONS, frame, ["session_key"])
        require_empty(old.alias("o").join(fresh.alias("n"), "session_key", "left")
                      .where("n.event_count IS NULL OR o.event_count > n.event_count"),
                      "Old session history would be lost")
        sessions, mapped, finalized = fresh.agg(F.count("*"), F.sum("event_count"),
                                                 F.count_if("is_finalized")).first()
        if mapped != eligible:
            raise ValueError("Session event reconciliation failed")
        report = dict(application=spark.sparkContext.applicationId, batch=trigger, batches=n,
                      events=total, mapped=mapped, missing=total-eligible, sessions=sessions,
                      finalized=finalized, censored=sessions-finalized, before=before)
        print("TV3_CANDIDATE", json.dumps(report), flush=True)
        if before != versions(spark, tables):
            raise RuntimeError("Concurrent input or session change before MERGE")
        fields = [k for k in fresh.columns if k not in ("session_key", "updated_batch_id")]
        same = " AND ".join(f"t.{k} <=> s.{k}" for k in fields)
        fresh.createOrReplaceTempView("tv3_session_handoff")
        try:
            spark.sql(f"""MERGE INTO {SESSIONS} t USING tv3_session_handoff s
                          ON t.session_key = s.session_key
                          WHEN MATCHED AND NOT ({same}) THEN UPDATE SET *
                          WHEN NOT MATCHED THEN INSERT *""").collect()
        finally:
            spark.catalog.dropTempView("tv3_session_handoff")
        spark.catalog.refreshTable(SESSIONS)
        actual = spark.table(SESSIONS).drop("updated_batch_id")
        expected = fresh.drop("updated_batch_id")
        if actual.count() != sessions:
            raise RuntimeError("Delta session count mismatch")
        require_empty(expected.exceptAll(actual), "Persisted session content mismatch")
        after = versions(spark, tables)
        if any(before[k] != after[k] for k in INPUTS):
            raise RuntimeError("Silver changed during handoff. Reconcile before ML.")
        report["after"] = after
        return report
    finally:
        for frame in reversed(frames):
            frame.unpersist()


def main():
    args = cli_args(__doc__)
    cfg = load_config(args.config)
    totals = [int(os.environ[k]) for k in ("TV3_EXPECT_EVENTS", "TV3_EXPECT_BATCHES")]
    spark = get_spark(cfg, "clickflow-tv3-session-handoff")
    try:
        result = handoff(spark, cfg, args.batch_id, *totals)
        print("TV3_HANDOFF_PASS", json.dumps(result, sort_keys=True), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
