"""ClickFlow ETL06–09: process all chunks of one verified historical day in ONE YARN application."""
import json
from pathlib import Path

from pyspark.sql import functions as F
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import (register, ingest, mark_failed, require, read_descriptor,
                           check_chunk, check_bid, file_info)
from common.silver_clean import read_ready, classify, split
from data_quality import (QUARANTINE, METRICS, assert_target, build_metrics,
                          verify_saved, merge_new)
from clean_events import (FACT, PROGRESS, MANIFEST, READY, verify_fact, update_progress)

ROOT = Path(__file__).resolve().parents[2]


def load_day(spark, config, anchor):
    descriptor = read_descriptor(spark, config, anchor)
    uri = descriptor["chunk_uri"].rsplit("/", 1)[0] + "/manifest.json"
    check_chunk(spark, uri, descriptor["manifest_sha256"])
    stage = json.loads(spark.read.text(uri, wholetext=True).first()["value"])
    start, end = stage["range"]
    require(start and start == end and stage["mode"] == "historical",
            "Expected a bounded single historical day")
    chunks = stage["chunks"]
    bids = [c["batch_id"] for c in chunks]
    require(0 < len(bids) <= 7 and len(set(bids)) == len(bids) and anchor in bids,
            "Expected at most seven chunks from one staging manifest")
    require(sum(c["record_count"] for c in chunks) == stage["selected_records"],
            "Stage record count mismatch")
    require(file_info(spark, descriptor["source_uri"])[2] == stage["raw_bytes"],
            "Raw file size mismatch")
    for c in chunks:
        bid = c["batch_id"]
        check_bid(bid)
        d = read_descriptor(spark, config, bid)
        require(d["manifest_sha256"] == descriptor["manifest_sha256"] and
                d["chunk_uri"] == uri.rsplit("/", 1)[0] + "/" + c["chunk_file"] and
                d["source_uri"] == descriptor["source_uri"] and
                d["source_file_id"] == stage["source_file_id"] and
                d["source_id"] == stage["source_id"] and
                d["raw_bytes"] == stage["raw_bytes"] and
                d["ingestion_mode"] == stage["mode"] and
                all(d[k] == c[k] for k in ("batch_id", "record_count", "chunk_checksum",
                                          "chunk_bytes", "event_date", "checksum")) and
                c["event_date"] in (start, None),
                "Descriptor does not match day manifest: " + bid)
    return stage, bids


def run_silver(spark, config, bids, anchor):
    schemas = json.loads((ROOT / "contracts/tables.json").read_text())["tables"]
    for table in (QUARANTINE, METRICS, FACT, PROGRESS):
        assert_target(spark, config, table, schemas[table])
    raw, manifests = read_ready(spark, config, bids)
    cached = []
    try:
        classified = classify(raw).persist()
        cached.append(classified)
        valid, rejected = split(classified)
        valid, rejected = valid.persist(), rejected.persist()
        cached.extend([valid, rejected])
        wide, metrics = build_metrics(classified)
        metrics = metrics.persist()
        cached.append(metrics)
        rows = wide.collect()
        expected = {m["batch_id"]: m["record_count"] for m in manifests}
        require(len(rows) == len(expected) and
                {r.batch_id: r.input_records for r in rows} == expected and
                all(r.input_records == r.VALID_EVENTS + r.REJECTED_EVENTS for r in rows),
                "Per-batch reconciliation failed")
        n, v, q = sum(expected.values()), valid.count(), rejected.count()
        require(n == v + q and v == sum(r.VALID_EVENTS for r in rows) and
                q == sum(r.REJECTED_EVENTS for r in rows), "Aggregate reconciliation failed")
        require(not rejected.where(F.col("reason").isNull() |
                                   (F.length("reason") == 0) |
                                   F.col("raw_payload").isNull()).take(1),
                "Missing quarantine traceability")
        require(metrics.count() == 12 * len(bids), "Expected 12 rules per batch")
        print(f"ETL07_DONE input={n} valid={v} rejected={q}", flush=True)

        # Never silently repair previously committed manifests with missing outputs.
        advanced = [m["batch_id"] for m in manifests if m["status"] in READY]
        if advanced:
            rsub = rejected.where(F.col("batch_id").isin(*advanced))
            msub = metrics.where(F.col("batch_id").isin(*advanced))
            vsub = valid.where(F.col("batch_id").isin(*advanced))
            verify_saved(spark, QUARANTINE, rsub, advanced, "observed_at", True)
            verify_saved(spark, METRICS, msub, advanced, "measured_at", True)
            verify_fact(spark, vsub, rsub, advanced, True)
        qb = verify_saved(spark, QUARANTINE, rejected, bids, "observed_at")
        mb = verify_saved(spark, METRICS, metrics, bids, "measured_at")
        merge_new(spark, QUARANTINE, rejected, "observed_at", "t.event_id = s.event_id", qb, q)
        merge_new(spark, METRICS, metrics, "measured_at",
                  "t.batch_id = s.batch_id AND t.rule_name = s.rule_name", mb, 12 * len(bids))
        qa = verify_saved(spark, QUARANTINE, rejected, bids, "observed_at", True)
        ma = verify_saved(spark, METRICS, metrics, bids, "measured_at", True)
        require(qa == q and ma == 12 * len(bids), "DQ persisted count mismatch")
        print(f"ETL08_DONE quarantine={qa} metrics={ma}", flush=True)
        require(not spark.table(QUARANTINE).join(valid.select("event_id"), "event_id").take(1),
                "Valid event found in quarantine")

        before = verify_fact(spark, valid, rejected, bids)
        if before < v:
            valid.createOrReplaceTempView("day_cleaned")
            spark.sql(f"""MERGE INTO {FACT} t USING day_cleaned s
                ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *""")
        after = verify_fact(spark, valid, rejected, bids, complete=True)
        facts = spark.table(FACT).where(F.col("batch_id").isin(*bids))
        unique = facts.select("event_id").distinct().count()
        require(after == unique == v, "Fact uniqueness failure")
        ids = ",".join("'" + b + "'" for b in bids)
        spark.sql(f"""UPDATE {MANIFEST} SET status='SILVER_READY',
            completed_at=current_timestamp(), error_message=NULL
            WHERE batch_id IN ({ids}) AND status='BRONZE_READY'""")
        states = {r.batch_id: r.status for r in spark.table(MANIFEST)
                  .where(F.col("batch_id").isin(*bids)).select("batch_id", "status").collect()}
        require(states == {m["batch_id"]: "SILVER_READY" if m["status"] == "BRONZE_READY"
                           else m["status"] for m in manifests}, "Manifest transition failed")
        progress = update_progress(spark, config, anchor)
        print(f"ETL09_DONE fact={after} inserted={after-before} unique={unique}", flush=True)

        print("=== BRONZE TO SILVER: SAME EVENTS ===")
        raw.alias("b").join(facts.alias("s"), "event_id").select(
            F.substring("event_id", 1, 12).alias("event_id"),
            F.col("b.event_time").alias("raw_time"), F.col("s.event_time").alias("clean_time"),
            F.col("b.brand").alias("raw_brand"), F.col("s.brand").alias("clean_brand"),
            F.col("b.price").alias("raw_price"), F.col("s.price").alias("clean_price")
        ).show(8, False)
        print("=== PERSISTED DATA QUALITY ===")
        spark.table(METRICS).where(F.col("batch_id").isin(*bids)).groupBy("rule_name").agg(
            F.sum("input_records").alias("input_records"),
            F.sum("affected_records").alias("affected_records")
        ).orderBy("rule_name").show(20, False)
        print("=== SILVER EVENT DISTRIBUTION ===")
        facts.groupBy("source_id", "event_type").count().orderBy("event_type").show(20, False)
        print("=== SOURCE PROGRESS ===")
        spark.table(PROGRESS).show(10, False)
        return {"input": n, "valid": v, "rejected": q, "fact_events": after,
                "distinct_event_ids": unique, "fact_inserted": after-before,
                "quarantine": qa, "metric_rows": ma, "manifest_states": states,
                "source_progress": progress}
    finally:
        for df in reversed(cached):
            df.unpersist()


def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    require(config["mode"] == "cluster", "This runner is for the shared cluster")
    spark = get_spark(config, "clickflow-etl06-09-historical-day")
    try:
        spark.sparkContext.setLogLevel("WARN")
        require(spark.sparkContext.master == "yarn", "Expected YARN")
        stage, bids = load_day(spark, config, args.batch_id)
        print("DAY_START " + json.dumps({"source": stage["source_id"], "range": stage["range"],
              "chunks": len(bids), "records": stage["selected_records"],
              "app_id": spark.sparkContext.applicationId}), flush=True)
        bronze = []
        for bid in bids:
            print("ETL06_REGISTER " + json.dumps(register(spark, config, bid)), flush=True)
            try:
                result = ingest(spark, config, bid)
            except Exception as exc:
                try:
                    mark_failed(spark, config, bid, exc)
                except Exception:
                    pass
                raise
            bronze.append(result)
            print("ETL06_RESULT " + json.dumps(result), flush=True)
        result = run_silver(spark, config, bids, args.batch_id)
        require(result["input"] == stage["selected_records"] == sum(b["after"] for b in bronze),
                "Day count mismatch")
        print("DAY_RESULT " + json.dumps({"status": "PASS", "source": stage["source_id"],
              "range": stage["range"], "chunks": len(bids), "spark_app_id": spark.sparkContext.applicationId,
              "bronze_records": sum(b["after"] for b in bronze), **result}), flush=True)
        print("DAY_PIPELINE_PASS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
