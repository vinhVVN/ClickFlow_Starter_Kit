"""ETL09: commit verified Silver events, advance manifest, update proven coverage.
Single writer. Reuse ETL07/08; no CSV reload, no changes to the data contract.
"""
import json
from datetime import date, timedelta
from pathlib import Path

FACT = "silver.fact_events"
PROGRESS = "silver.source_progress"
MANIFEST = "bronze.ingestion_manifest"
READY = ("SILVER_READY", "PUBLISHED")
ROOT = Path(__file__).resolve().parents[2]


def coverage_prefix(stage, ready_ids):
    """Full-day coverage from a trusted, full-scan ETL05 staging manifest.
    Stop at the first missing day/chunk; unknown dates cannot certify a day.
    Return [start, end) as dates, or None.
    """
    start, last = stage["range"]
    if not start or not last:
        return None  # no approved explicit interval
    start, last = date.fromisoformat(start), date.fromisoformat(last)
    if start > last:
        raise ValueError("Invalid staging range")
    by_day = {}
    for chunk in stage["chunks"]:
        day = chunk["event_date"]
        if day is None:
            # Conservative: also finish any unknown-time chunks included in this stage.
            if chunk["batch_id"] not in ready_ids:
                return None
            continue
        d = date.fromisoformat(day)
        if not start <= d <= last:
            raise ValueError("Chunk outside staging range")
        by_day.setdefault(d, set()).add(chunk["batch_id"])
    end = start
    while end <= last and by_day.get(end) and by_day[end] <= ready_ids:
        end += timedelta(days=1)
    return (start, end) if end > start else None


def combine_coverage(old, new, mode):
    """One contiguous interval/source; never jump a gap or shrink the interval."""
    if new is None:
        return old
    if old is None:
        # First interval must come from verified historical ingestion.
        return new if mode == "historical" else None
    if new[0] > old[1] or new[1] < old[0]:
        return old
    return min(old[0], new[0]), max(old[1], new[1])


def create_local_tables(spark, config):
    ddl = (ROOT / "contracts/create_tables.sql").read_text(encoding="utf-8")
    ddl = "\n".join(line for line in ddl.splitlines() if not line.startswith("--"))
    prefixes = ("CREATE TABLE IF NOT EXISTS " + FACT + " ",
                "CREATE TABLE IF NOT EXISTS " + PROGRESS + " ")
    for stmt in ddl.split(";"):
        if stmt.strip().startswith(prefixes):
            spark.sql(stmt.strip().replace("${ROOT}", config["storage"]["root"]))


def verify_fact(spark, valid, rejected, bids, complete=False):
    from pyspark.sql import functions as F
    from common.bronze import require
    actual = spark.table(FACT).where(F.col("batch_id").isin(*bids))
    all_facts = spark.table(FACT)
    require(not all_facts.join(valid.select("event_id"), "event_id")
            .where(F.col("batch_id").isNull() | ~F.col("batch_id").isin(*bids)).take(1),
            "Fact event_id belongs to another batch")
    require(not all_facts.join(rejected.select("event_id"), "event_id").take(1),
            "Rejected event found in fact_events")
    require(not actual.exceptAll(valid).take(1), "Fact payload conflict or duplicate")
    if complete:
        require(not valid.exceptAll(actual).take(1), "Missing Silver events")
    return actual.count()


def proven_interval(spark, config, bid):
    """Discover the existing stage manifest next to the registered chunk.
    Verify its digest against the ETL06 registration descriptor, then compare
    the ENTIRE expected inventory with the catalog (not just registered chunks).
    """
    from pyspark.sql import functions as F
    from common.bronze import (manifest_row, read_descriptor, check_chunk,
                               check_bid, require)
    row = manifest_row(spark, bid)
    uri = row["chunk_uri"].rsplit("/", 1)[0] + "/manifest.json"
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return None, row["ingestion_mode"], "NO_STAGE_MANIFEST"
    descriptor = read_descriptor(spark, config, bid)
    require(0 < fs.getFileStatus(p).getLen() <= 8 * 1024 * 1024,
            "Stage manifest missing or unusually large")
    check_chunk(spark, uri, descriptor["manifest_sha256"])
    stage = json.loads(spark.read.text(uri, wholetext=True).first()["value"])
    chunks = stage["chunks"]
    ids = [c["batch_id"] for c in chunks]
    require(0 < len(ids) <= 10000 and len(ids) == len(set(ids)) and bid in ids,
            "Invalid staging inventory")
    for key in ids:
        check_bid(key)
    require(stage["source_id"] == row["source_id"] and
            stage["source_file_id"] == row["source_file_id"] and
            stage["mode"] == row["ingestion_mode"] and
            stage["raw_bytes"] == row["raw_bytes"] and
            sum(c["record_count"] for c in chunks) == stage["selected_records"]
            <= stage["logical_records"], "Staging manifest mismatch")
    actual = spark.table(MANIFEST).where(F.col("batch_id").isin(*ids)).collect()
    require(len(actual) == len({x.batch_id for x in actual}), "Duplicate manifest key")
    registered = {x.batch_id: x.asDict() for x in actual}
    ready = set()
    for c in chunks:
        key = c["batch_id"]
        require(c["source_id"] == stage["source_id"] and
                c["source_file_id"] == stage["source_file_id"] and
                c["checksum"] == stage["source_file_id"] and
                c["ingestion_mode"] == stage["mode"] and
                c["chunk_file"] == key + ".jsonl.gz" and
                0 < c["record_count"] <= 50000, "Invalid expected chunk")
        if key not in registered:
            continue
        r = registered[key]
        fields = ("source_id", "source_file_id", "checksum", "chunk_checksum",
                  "record_count", "ingestion_mode")
        require(all(r[k] == c[k] for k in fields) and
                (str(r["event_date"]) if r["event_date"] else None) == c["event_date"] and
                r["chunk_uri"] == uri.rsplit("/", 1)[0] + "/" + c["chunk_file"],
                "Registered chunk differs from verified inventory")
        if r["status"] in READY:
            ready.add(key)
    interval = coverage_prefix(stage, ready)
    if interval:
        # A different registered stage/file in this interval needs explicit reconciliation.
        extra = spark.table(MANIFEST).where(
            (F.col("source_id") == stage["source_id"]) &
            (F.col("event_date") >= F.lit(interval[0])) &
            (F.col("event_date") < F.lit(interval[1])) &
            ~F.col("batch_id").isin(*ids))
        if extra.take(1):
            return None, stage["mode"], "OVERLAPPING_REGISTERED_STAGE"
    return interval, stage["mode"], "COMPLETE_PREFIX" if interval else "INCOMPLETE_OR_UNBOUNDED"


def update_progress(spark, config, bid):
    from pyspark.sql import functions as F
    from common.bronze import manifest_row, require
    from common.identity import SOURCES
    source = manifest_row(spark, bid)["source_id"]
    require(source in SOURCES, "Unknown source")
    interval, mode, reason = proven_interval(spark, config, bid)
    rows = spark.table(PROGRESS).where(F.col("source_id") == source).select(
        F.date_format("coverage_start", "yyyy-MM-dd HH:mm:ss").alias("lo"),
        F.date_format("complete_through", "yyyy-MM-dd HH:mm:ss").alias("hi")
    ).take(2)
    require(len(rows) <= 1, "Duplicate source_progress key")
    old = None
    if rows:
        lo, hi = rows[0]
        require(lo and hi and lo.endswith(" 00:00:00") and hi.endswith(" 00:00:00")
                and lo < hi, "Invalid existing day coverage")
        old = date.fromisoformat(lo[:10]), date.fromisoformat(hi[:10])
    new = combine_coverage(old, interval, mode)
    if new == old:
        return {"source_id": source, "action": "UNCHANGED", "reason": reason if interval is None else "NO_CONTIGUOUS_EXTENSION",
                "coverage": [str(d) for d in old] if old else None}
    lo, hi = new
    spark.sql(f"""MERGE INTO {PROGRESS} t
        USING (SELECT '{source}' AS source_id, TIMESTAMP '{lo} 00:00:00' AS coverage_start,
            TIMESTAMP '{hi} 00:00:00' AS complete_through, current_timestamp() AS updated_at) s
        ON t.source_id = s.source_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    after = spark.table(PROGRESS).where(F.col("source_id") == source).select(
        F.date_format("coverage_start", "yyyy-MM-dd").alias("lo"),
        F.date_format("complete_through", "yyyy-MM-dd").alias("hi")).take(2)
    require(len(after) == 1 and tuple(after[0]) == (str(lo), str(hi)), "Coverage postcheck failed")
    return {"source_id": source, "action": "ADVANCED", "coverage": [str(lo), str(hi)]}


def main():
    from pyspark.sql import functions as F
    from common.config_loader import cli_args, load_config
    from common.spark_session import get_spark
    from common.bronze import require
    from common.silver_clean import read_ready, classify, split
    # Same directory as this Spark driver; reuse tested ETL08 helpers.
    from data_quality import (resolve_input, assert_target, build_metrics,
                              verify_saved, QUARANTINE, METRICS)

    args = cli_args(__doc__)
    config = load_config(args.config)
    bids, prior = resolve_input(config, args.batch_id)
    spark = get_spark(config, "clickflow-etl09-silver-events")
    cached = []
    try:
        spark.sparkContext.setLogLevel("WARN")
        require(spark.sparkContext.master == config["spark"]["master"], "Wrong Spark master")
        raw, manifests = read_ready(spark, config, bids)
        if config["mode"] == "local":
            create_local_tables(spark, config)
        schemas = json.loads((ROOT / "contracts/tables.json").read_text())["tables"]
        for name in (FACT, PROGRESS, QUARANTINE, METRICS):
            assert_target(spark, config, name, schemas[name])

        classified = classify(raw).cache()
        cached.append(classified)
        valid, rejected = split(classified)
        valid, rejected = valid.cache(), rejected.cache()
        cached.extend([valid, rejected])
        summary, metrics = build_metrics(classified)
        metrics = metrics.cache()
        cached.append(metrics)
        counts = summary.collect()  # bounded batch aggregates, not event records
        expected = {m["batch_id"]: m["record_count"] for m in manifests}
        require(len(counts) == len(expected) and
                {r.batch_id: r.input_records for r in counts} == expected and
                all(r.input_records == r.VALID_EVENTS + r.REJECTED_EVENTS for r in counts),
                "Per-batch reconciliation failed")
        n, v, q = sum(expected.values()), valid.count(), rejected.count()
        require(n == v + q and v == sum(r.VALID_EVENTS for r in counts), "Counts mismatch")
        if prior is not None:
            require(prior["counts"] == {"input": n, "valid": v, "rejected": q},
                    "ETL07 evidence mismatch")

        # ETL08 must be complete, not just logged PASS. Compare full business columns.
        require(verify_saved(spark, QUARANTINE, rejected, bids, "observed_at", True) == q,
                "ETL08 quarantine incomplete")
        require(verify_saved(spark, METRICS, metrics, bids, "measured_at", True) == 12 * len(bids),
                "ETL08 metrics incomplete")
        require(not spark.table(QUARANTINE).join(valid.select("event_id"), "event_id").take(1),
                "Valid event already quarantined")

        before = verify_fact(spark, valid, rejected, bids)
        advanced = [m["batch_id"] for m in manifests if m["status"] in READY]
        if advanced:
            require(not valid.where(F.col("batch_id").isin(*advanced)).exceptAll(
                spark.table(FACT).where(F.col("batch_id").isin(*advanced))).take(1),
                "Advanced manifest has missing facts")
        if before < v:
            valid.createOrReplaceTempView("cleaned_batch")
            spark.sql(f"""MERGE INTO {FACT} t USING cleaned_batch s
                ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *""")
        after = verify_fact(spark, valid, rejected, bids, complete=True)
        require(after == v, "Fact postcheck failed")
        facts = spark.table(FACT).where(F.col("batch_id").isin(*bids))
        unique = facts.select("event_id").distinct().count()
        require(unique == after, "Duplicate Silver event_id")
        # Only after both fact and ETL08 are verified, advance status (never regress PUBLISHED).
        ids_sql = ",".join("'" + b + "'" for b in bids)  # validated by read_ready
        if any(m["status"] == "BRONZE_READY" for m in manifests):
            spark.sql(f"""UPDATE {MANIFEST} SET status='SILVER_READY',
                completed_at=current_timestamp(), error_message=NULL
                WHERE batch_id IN ({ids_sql}) AND status='BRONZE_READY'""")
        states = {r.batch_id: r.status for r in spark.table(MANIFEST)
                  .where(F.col("batch_id").isin(*bids)).select("batch_id", "status").collect()}
        require(states == {m["batch_id"]: "SILVER_READY" if m["status"] == "BRONZE_READY"
                           else m["status"] for m in manifests}, "Manifest postcheck failed")

        # Separate Delta commit: if coverage update fails, retry same batch safely.
        # Fixture is synthetic; never establish source coverage from it.
        progress = ([{"action": "UNCHANGED", "reason": "SYNTHETIC_FIXTURE"}]
                    if prior and prior["scope"] == "REUSED_ETL06_LOCAL_FIXTURE"
                    else [update_progress(spark, config, b) for b in bids])
        print("=== Persisted Silver events ===")
        facts.printSchema()
        facts.groupBy("source_id", "event_type").count().orderBy("source_id", "event_type").show(20, False)
        facts.select("source_id", "event_time", "event_type", "product_key", "price",
                     "price_valid", "session_missing").show(8, False)
        print("=== Manifest status ===")
        spark.table(MANIFEST).where(F.col("batch_id").isin(*bids)).groupBy("source_id", "status").count().show()
        print("=== Source progress (UTC) ===")
        spark.table(PROGRESS).show(10, False)
        if prior and prior["scope"] == "REUSED_ETL06_LOCAL_FIXTURE":
            require(not spark.table(PROGRESS).take(1), "Fixture must not certify real coverage")
        print("SOURCE_PROGRESS " + json.dumps(progress), flush=True)
        print(f"FACT_EVENTS_UNIQUE count={unique}", flush=True)
        print(f"ETL09_RECONCILIATION input={n} valid={v} rejected={q}")
        print(f"FACT_EVENTS before={before} inserted={after-before} after={after}")
        print("ETL09_RESULT " + json.dumps({
            "task": "ETL09", "status": "PASS", "scope": prior["scope"] if prior else config["mode"].upper() + "_BATCH",
            "spark_app_id": spark.sparkContext.applicationId, "spark_version": spark.version,
            "lakehouse": config["storage"]["root"], "batch_ids": bids,
            "counts": {"input": n, "valid": v, "rejected": q},
            "fact_events": {"before": before, "inserted": after-before, "after": after, "distinct_event_ids": unique},
            "manifest_states": states, "progress": progress
        }), flush=True)
        print("ETL09_PASS", flush=True)
    finally:
        for df in cached:
            df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
