"""ETL10 Fast Resume (phase3 v2): bounded batches in one YARN application.
Skip SILVER_READY/PUBLISHED; strict recovery for incomplete batches;
new batches retain identity/DQ/count checks, with global exact-ID audit at handoff.
Single writer only.
"""
import json
from datetime import date, timedelta
from functools import reduce
from time import monotonic

from pyspark import StorageLevel
from pyspark.sql import functions as F
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import (
    ADVANCED, STATUSES, IMMUTABLE, MANIFEST_FIELDS, EVENT_FIELDS, RAW,
    require, ddl, assert_contract, validate_descriptor, read_descriptor,
    check_chunk, file_info,
)
from run_day import run_silver
from common.silver_clean import classify, split
from data_quality import (QUARANTINE, METRICS, assert_target, build_metrics)
from clean_events import FACT, PROGRESS, READY, update_progress
from pathlib import Path

MANIFEST = "bronze.ingestion_manifest"
EVENTS = "bronze.events"
GROUP_CHUNKS = 12  # at most 600k rows; not a Spark partition count


def load_range(spark, cfg, anchor):
    d = read_descriptor(spark, cfg, anchor)
    base = d["chunk_uri"].rsplit("/", 1)[0]
    uri = base + "/manifest.json"
    _, _, size = file_info(spark, uri)
    require(0 < size <= 8 * 1024 * 1024, "Stage inventory too large")
    check_chunk(spark, uri, d["manifest_sha256"])
    stage = json.loads(spark.read.text(uri, wholetext=True).first()["value"])
    lo, hi = stage["range"]
    require(lo and hi and date.fromisoformat(lo) <= date.fromisoformat(hi),
            "Expected bounded route")
    chunks = stage["chunks"]
    ids = [c["batch_id"] for c in chunks]
    require(0 < len(ids) <= 2000 and len(set(ids)) == len(ids) and anchor in ids,
            "Invalid stage inventory")
    require(sum(c["record_count"] for c in chunks) == stage["selected_records"] <= stage["logical_records"],
            "Inventory count mismatch")
    require(file_info(spark, d["source_uri"])[2] == stage["raw_bytes"],
            "CSV source size differs")
    root = cfg["storage"]["root"].rstrip("/")
    paths = [root + "/staging/_registration/" + b + ".json" for b in ids]
    # Collect only bounded metadata, not events.
    rows = spark.read.text(paths, wholetext=True).collect()
    descriptors = [json.loads(r.value) for r in rows]
    lookup = {x["batch_id"]: x for x in descriptors}
    require(len(rows) == len(lookup) == len(ids) and set(lookup) == set(ids),
            "Missing/duplicate descriptor")
    for c in chunks:
        x = lookup[c["batch_id"]]
        validate_descriptor(x, root)
        require(x["source_id"] == stage["source_id"] and
                x["source_file_id"] == stage["source_file_id"] and
                x["ingestion_mode"] == stage["mode"] and
                x["raw_bytes"] == stage["raw_bytes"] and
                x["source_uri"] == d["source_uri"] and
                x["manifest_sha256"] == d["manifest_sha256"] and
                x["chunk_uri"] == base + "/" + c["chunk_file"] and
                all(x[k] == c[k] for k in ("batch_id","source_id","source_file_id",
                    "checksum","chunk_checksum","chunk_bytes","record_count","event_date","ingestion_mode")) and
                (c["event_date"] is None or lo <= c["event_date"] <= hi),
                "Descriptor/inventory mismatch")
    return stage, [lookup[c["batch_id"]] for c in sorted(chunks, key=lambda x:(x["event_date"] or "", x["batch_id"]))]


def bulk_bronze(spark, descriptors, logical_records, fresh=False):
    bids = [d["batch_id"] for d in descriptors]
    expected = {d["batch_id"]:d["record_count"] for d in descriptors}
    total = sum(expected.values())
    def manifest_tuple(d):
        return tuple(date.fromisoformat(d[k]) if k=="event_date" and d[k] else d[k] for k in IMMUTABLE)
    # A single metadata MERGE for this group.
    meta = spark.createDataFrame([manifest_tuple(d) for d in descriptors], ddl(MANIFEST_FIELDS[:11]))
    existing = spark.table(MANIFEST).where(F.col("batch_id").isin(*bids))
    old_rows = existing.collect()
    old = {r.batch_id:r.asDict() for r in old_rows}
    require(len(old_rows)==len(old), "Duplicate manifest ID")
    for d in descriptors:
        if d["batch_id"] in old:
            r = old[d["batch_id"]]
            require(tuple(r[k] for k in IMMUTABLE)==manifest_tuple(d) and r["status"] in STATUSES,
                    "Immutable manifest conflict")
    require(not fresh or not old, "Fresh batch unexpectedly registered")
    # Distributed SHA-256 of the compressed chunk bytes; no full dataset on driver.
    paths = [d["chunk_uri"] for d in descriptors]
    hashes = spark.read.format("binaryFile").load(paths).select(
        F.regexp_extract("path", r"/([^/]+)\.jsonl\.gz$", 1).alias("batch_id"),
        "length", F.sha2("content",256).alias("sha")).collect()
    require(len(hashes)==len(bids) and
            {r.batch_id:(r.length,r.sha) for r in hashes} ==
            {d["batch_id"]:(d["chunk_bytes"],d["chunk_checksum"]) for d in descriptors},
            "HDFS chunk byte checksum mismatch")
    if len(old)<len(bids):
        meta.withColumn("status",F.lit("PREPARED")).withColumn("created_at",F.current_timestamp()) \
            .withColumn("completed_at",F.lit(None).cast("timestamp")) \
            .withColumn("error_message",F.lit(None).cast("string")).createOrReplaceTempView("range_manifest")
        spark.sql(f"MERGE INTO {MANIFEST} t USING range_manifest s ON t.batch_id=s.batch_id WHEN NOT MATCHED THEN INSERT *")
    raw = spark.read.schema(ddl([(n,t) for n,t in EVENT_FIELDS if n!="ingested_at"])).option("mode","FAILFAST").json(paths)
    raw = raw.withColumn("_physical_batch", F.regexp_extract(F.input_file_name(), r"/([^/]+)\.jsonl\.gz$", 1))
    raw = raw.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        # Bind parsed row to its physical chunk and validate namespace/identity.
        source_meta = meta.select("batch_id", F.col("source_id").alias("_source"),
            F.col("source_file_id").alias("_file"), F.col("ingestion_mode").alias("_mode"))
        joined = raw.join(F.broadcast(source_meta),"batch_id","left")
        canon = F.concat(F.lit('["'),F.col("source_id"),F.lit('","'),F.col("source_file_id"),
                         F.lit('",'),F.col("source_row_number").cast("string"),F.lit("]"))
        ok = F.col("_source").isNotNull() & F.col("batch_id").eqNullSafe(F.col("_physical_batch")) & \
            F.col("source_id").eqNullSafe(F.col("_source")) & F.col("source_file_id").eqNullSafe(F.col("_file")) & \
            F.col("ingestion_mode").eqNullSafe(F.col("_mode")) & F.col("source_row_number").between(1,logical_records) & \
            F.col("event_id").eqNullSafe(F.sha2(canon,256)) & F.col("event_id").isNotNull() & \
            (F.col("source_error").isNull() | ((F.col("source_error")=="FIELD_COUNT") & F.col("raw_payload").isNotNull()))
        stats = joined.groupBy("batch_id").agg(F.count("*").alias("n"),F.countDistinct("event_id").alias("u"),
            F.sum(F.when(F.coalesce(ok,F.lit(False)),0).otherwise(1)).alias("bad")).collect()
        # Per-batch stats already prove total count; one extra aggregate catches
        # duplicate IDs across different chunks of this group.
        require({r.batch_id:r.n for r in stats}==expected and all(r.n==r.u and r.bad==0 for r in stats)
                and raw.select("event_id").distinct().count()==total, "Raw group count/identity mismatch")
        target = spark.table(EVENTS)
        prior = target.where(F.col("batch_id").isin(*bids))
        old_count = prior.count()
        if fresh:
            # Manifest was absent before this attempt; a previous successful writer
            # cannot own these batch IDs. Fail closed on unexpected orphan rows.
            require(old_count == 0, "Fresh group already contains Bronze rows")
            added = total
        else:
            matches = target.alias("t").join(raw.alias("s"), "event_id")
            equal = reduce(lambda a,b:a&b,[F.col("t."+c).eqNullSafe(F.col("s."+c)) for c in RAW if c!="event_id"])
            require(not matches.where(~equal | F.col("t.ingested_at").isNull()).take(1),
                    "Immutable event conflict across batches")
            require(not prior.select("event_id").join(raw.select("event_id"),"event_id","left_anti").take(1),
                    "Unexpected existing Bronze data")
            missing = raw.join(target.select("event_id"),"event_id","left_anti")
            missing_counts = {r.batch_id:r["count"] for r in missing.groupBy("batch_id").count().collect()}
            added = sum(missing_counts.values())
            require(old_count+added==total,"Existing duplicates or missing batch ownership")
            require(not any(old[b]["status"] in ADVANCED and missing_counts.get(b,0) for b in old),
                    "Committed manifest missing events")
        if added:
            raw.withColumn("ingested_at",F.current_timestamp()).select(*[n for n,_ in EVENT_FIELDS]) \
                .createOrReplaceTempView("range_events")
            spark.sql(f"MERGE INTO {EVENTS} t USING range_events s ON t.event_id=s.event_id WHEN NOT MATCHED THEN INSERT *")
        after = spark.table(EVENTS).where(F.col("batch_id").isin(*bids))
        counts = after.groupBy("batch_id").agg(F.count("*").alias("n"),F.countDistinct("event_id").alias("u")).collect()
        require({r.batch_id:r.n for r in counts}==expected and all(r.n==r.u for r in counts),
                "Bronze persisted counts differ")
        if not fresh:
            require(not after.select(*RAW).exceptAll(raw.select(*RAW)).take(1) and
                    not raw.select(*RAW).exceptAll(after.select(*RAW)).take(1),
                    "Bronze payload mismatch")
        ids = ",".join("'"+b+"'" for b in bids)
        spark.sql(f"""UPDATE {MANIFEST} SET status='BRONZE_READY', completed_at=current_timestamp(),
                       error_message=NULL WHERE batch_id IN ({ids}) AND status IN ('PREPARED','FAILED')""")
        states = spark.table(MANIFEST).where(F.col("batch_id").isin(*bids)).select("batch_id","status").collect()
        require(len(states)==len(bids) and {r.batch_id for r in states}==set(bids) and
                all(r.status in ADVANCED for r in states),"Bronze manifest transition failed")
        return {"input":total,"before":old_count,"inserted":added,"after":total}
    finally:
        raw.unpersist()


def fresh_silver(spark, ds):
    """Normal path for NEW batches only: one DQ aggregate, insert-only MERGEs,
    bounded per-batch output reconciliation, no previews or reclassification.
    Retries with existing incomplete manifests use the original strict runner.
    """
    bids = [d["batch_id"] for d in ds]
    expected = {d["batch_id"]: d["record_count"] for d in ds}
    # bulk_bronze has just proven identity/counts and committed BRONZE_READY.
    raw = spark.table(EVENTS).where(F.col("batch_id").isin(*bids))
    c = classify(raw).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        valid, rejected = split(c)
        wide, _ = build_metrics(c)
        rows = wide.collect()
        require(len(rows) == len(expected) and
                {r.batch_id: r.input_records for r in rows} == expected and
                all(r.input_records == r.VALID_EVENTS + r.REJECTED_EVENTS for r in rows),
                "DQ per-batch reconciliation failed")
        expected_v = {r.batch_id: r.VALID_EVENTS for r in rows}
        expected_q = {r.batch_id: r.REJECTED_EVENTS for r in rows}
        v, q = sum(expected_v.values()), sum(expected_q.values())
        # Materialize only batch-level aggregates locally; never collect raw events.
        rule_names = [n for n in wide.columns if n not in ("batch_id", "source_id", "input_records")]
        require(len(rule_names) == 12, "Expected 12 DQ rules")
        metric_records = [(r.batch_id, r.source_id, name, r.input_records, r[name])
                          for r in rows for name in rule_names]
        metrics = spark.createDataFrame(metric_records,
            "batch_id string, source_id string, rule_name string, input_records long, affected_records long")
        # Fresh-only fast path. An orphan in any output table is not silently adopted.
        def scoped(table):
            return spark.table(table).where(F.col("batch_id").isin(*bids))
        existing = scoped(FACT).select("batch_id").limit(1).unionByName(
            scoped(QUARANTINE).select("batch_id").limit(1)).unionByName(
            scoped(METRICS).select("batch_id").limit(1))
        require(not existing.take(1), "Unexpected orphan Silver/DQ rows in a fresh group")
        # Global keys preserve the original idempotency semantics. No destructive writes.
        def merge(table, df, condition):
            name = "_fast_" + table.split(".")[-1]
            df.createOrReplaceTempView(name)
            try:
                spark.sql(f"MERGE INTO {table} t USING {name} s ON {condition} WHEN NOT MATCHED THEN INSERT *")
            finally:
                spark.catalog.dropTempView(name)
        if q:
            require(not rejected.where(F.col("reason").isNull() |
                        (F.length("reason")==0) | F.col("raw_payload").isNull()).take(1),
                    "Quarantine reason/payload missing")
            merge(QUARANTINE, rejected.withColumn("observed_at", F.current_timestamp()),
                  "t.event_id=s.event_id")
        merge(METRICS, metrics.withColumn("measured_at", F.current_timestamp()),
              "t.batch_id=s.batch_id AND t.rule_name=s.rule_name")
        if v:
            merge(FACT, valid, "t.event_id=s.event_id")
        # One bounded reconciliation action for all three outputs. Exact payload
        # comparisons on retry remain in run_day; route/global exact IDs in final audit.
        def counts(table, key, time_col, kind):
            return scoped(table).groupBy("batch_id").agg(
                F.count("*").alias("n"), F.countDistinct(key).alias("u"),
                F.sum(F.when(F.col(time_col).isNull(),1).otherwise(0)).alias("bad")
            ).withColumn("kind", F.lit(kind))
        stat = counts(FACT,"event_id","ingested_at","fact").unionByName(
            counts(QUARANTINE,"event_id","observed_at","quarantine")).unionByName(
            counts(METRICS,"rule_name","measured_at","metric")).collect()
        want = {("fact",b):n for b,n in expected_v.items() if n}
        want.update({("quarantine",b):n for b,n in expected_q.items() if n})
        want.update({("metric",b):12 for b in bids})
        require({(r.kind,r.batch_id):r.n for r in stat} == want and
                all(r.n == r.u and r.bad == 0 for r in stat),
                "Persisted Silver/DQ counts or keys mismatch")
        # Metrics are small; ensure exact values once before transition.
        actual = scoped(METRICS).select("batch_id","source_id","rule_name","input_records","affected_records").collect()
        require(sorted(tuple(r) for r in actual) == sorted(metric_records), "Persisted DQ metric values mismatch")
        ids = ",".join("'" + b + "'" for b in bids)
        spark.sql(f"""UPDATE {MANIFEST} SET status='SILVER_READY',
            completed_at=current_timestamp(), error_message=NULL
            WHERE batch_id IN ({ids}) AND status='BRONZE_READY'""")
        states = {r.batch_id:r.status for r in spark.table(MANIFEST).where(F.col("batch_id").isin(*bids))
                  .select("batch_id","status").collect()}
        require(states == {b:"SILVER_READY" for b in bids}, "Manifest transition failed")
        print(f"ETL07_DONE input={v+q} valid={v} rejected={q}",flush=True)
        print(f"ETL08_DONE quarantine={q} metrics={len(metric_records)}",flush=True)
        print(f"ETL09_DONE fact={v} inserted={v} unique={v}",flush=True)
        return {"input":v+q,"valid":v,"rejected":q,"fact_inserted":v}
    finally:
        c.unpersist()


def route_totals(spark, ds):
    """Read only small manifest/DQ tables; final historical audit checks exact IDs."""
    bids = [d["batch_id"] for d in ds]
    expected = {d["batch_id"]:d["record_count"] for d in ds}
    state = spark.table(MANIFEST).where(F.col("batch_id").isin(*bids)).select(
        "batch_id","record_count","status").collect()
    require(len(state)==len(expected) and {r.batch_id:r.record_count for r in state}==expected
            and all(r.status in READY for r in state),"Not all route batches are Silver ready")
    rows = spark.table(METRICS).where(F.col("batch_id").isin(*bids)).where(
        F.col("rule_name").isin("VALID_EVENTS","REJECTED_EVENTS")).select(
        "batch_id","rule_name","input_records","affected_records").collect()
    require(len(rows)==2*len(expected) and len({(r.batch_id,r.rule_name) for r in rows})==len(rows)
            and all(r.input_records==expected[r.batch_id] and 0<=r.affected_records<=r.input_records for r in rows),
            "Missing/invalid route reconciliation metric")
    v = {r.batch_id:r.affected_records for r in rows if r.rule_name=="VALID_EVENTS"}
    q = {r.batch_id:r.affected_records for r in rows if r.rule_name=="REJECTED_EVENTS"}
    require(all(v[b]+q[b]==n for b,n in expected.items()),"Route count mismatch")
    return {"input":sum(expected.values()),"valid":sum(v.values()),"rejected":sum(q.values())}


def main():
    args=cli_args(__doc__)
    cfg=load_config(args.config)
    require(cfg["mode"]=="cluster","Expected cluster config")
    spark=get_spark(cfg,"clickflow-historical-incremental-range")
    t=monotonic()
    try:
        spark.sparkContext.setLogLevel("WARN")
        require(spark.sparkContext.master=="yarn","Expected YARN")
        assert_contract(spark,cfg)
        stage, ds=load_range(spark,cfg,args.batch_id)
        require(stage["mode"] in ("historical","incremental"),"Kafka route must use streaming consumer")
        print("RANGE_START "+json.dumps({"source":stage["source_id"],"range":stage["range"],
              "mode":stage["mode"],"rows":stage["selected_records"],"chunks":len(ds),
              "app_id":spark.sparkContext.applicationId}),flush=True)
        schemas = json.loads((Path(__file__).resolve().parents[2]/"contracts/tables.json").read_text())["tables"]
        for table in (FACT,QUARANTINE,METRICS,PROGRESS):
            assert_target(spark,cfg,table,schemas[table])
        # Reduce task scheduling overhead on 3-core lab cluster. AQE remains enabled.
        spark.conf.set("spark.sql.shuffle.partitions","12")
        # Snapshot statuses once to avoid redoing completed groups after a failed task.
        # Only a single writer may run (existing Airflow pool and local runner lock).
        bids = [d["batch_id"] for d in ds]
        old_rows = spark.table(MANIFEST).where(F.col("batch_id").isin(*bids)).collect()
        old = {r.batch_id:r.asDict() for r in old_rows}
        require(len(old_rows)==len(old),"Duplicate manifest ID")
        for d in ds:
            if d["batch_id"] in old:
                r = old[d["batch_id"]]
                template = {k:(date.fromisoformat(d[k]) if k=="event_date" and d[k] else d[k]) for k in IMMUTABLE}
                require(all(r[k]==template[k] for k in IMMUTABLE) and r["status"] in STATUSES,
                        "Existing immutable manifest conflict")
        inserted = {"bronze_inserted":0,"fact_inserted":0}
        skipped = [d for d in ds if d["batch_id"] in old and old[d["batch_id"]]["status"] in READY]
        skip_ids = {d["batch_id"] for d in skipped}
        pending = [d for d in ds if d["batch_id"] not in skip_ids]
        print("FAST_RESUME "+json.dumps({"skip_committed":len(skipped),"pending":len(pending),
              "skip_records":sum(d["record_count"] for d in skipped),"group_chunks":GROUP_CHUNKS}),flush=True)
        for i in range(0,len(pending),GROUP_CHUNKS):
            group=pending[i:i+GROUP_CHUNKS]
            group_bids=[d["batch_id"] for d in group]
            fresh=all(b not in old for b in group_bids)
            tgroup=monotonic()
            print("FAST_GROUP_START "+json.dumps({"group":i//GROUP_CHUNKS+1,"chunks":len(group),
                  "records":sum(d["record_count"] for d in group),"path":"fresh" if fresh else "strict-retry"}),flush=True)
            b=bulk_bronze(spark,group,stage["logical_records"],fresh=fresh)
            s=fresh_silver(spark,group) if fresh else run_silver(spark,cfg,group_bids,group_bids[0])
            require(b["input"]==s["input"],"Bronze/Silver count mismatch")
            inserted["bronze_inserted"]+=b["inserted"];inserted["fact_inserted"]+=s["fact_inserted"]
            print("RANGE_GROUP "+json.dumps({"group":i//GROUP_CHUNKS+1,**b,"silver":s,
                  "seconds":round(monotonic()-tgroup,2),"total_inserted":inserted}),flush=True)
        totals=route_totals(spark,ds)|inserted
        require(totals["input"]==stage["selected_records"]==totals["valid"]+totals["rejected"],
                "Range totals differ")
        # Coverage is proven once per route, not once per group.
        print("SOURCE_PROGRESS "+json.dumps(update_progress(spark,cfg,args.batch_id)),flush=True)
        # On the final group a complete route must be covered. October backfill
        # can remain disjoint until its final group meets the existing Nov-01 interval.
        lo, hi = stage["range"]
        progress = spark.table("silver.source_progress").where(F.col("source_id")==stage["source_id"]).select(
            F.date_format("coverage_start","yyyy-MM-dd").alias("lo"),
            F.date_format("complete_through","yyyy-MM-dd").alias("hi")).take(2)
        require(len(progress)==1 and progress[0].lo<=lo and
                progress[0].hi >= (date.fromisoformat(hi)+timedelta(days=1)).isoformat(),
                "Range stored but contiguous coverage not proven")
        print("RANGE_RESULT "+json.dumps({**totals,"source":stage["source_id"],"range":stage["range"],
              "mode":stage["mode"],"app_id":spark.sparkContext.applicationId,"seconds":round(monotonic()-t,2)}),flush=True)
        print("RANGE_PASS",flush=True)
    finally:
        spark.stop()

if __name__=="__main__": main()
