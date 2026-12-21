"""ETL10: process a verified stage range in bounded groups in one Spark application.
Reuse ETL07–09 cleaning, quarantine, metrics and coverage. Single writer only.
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


def bulk_bronze(spark, descriptors, logical_records):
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
    require(not raw.where(~F.col("batch_id").eqNullSafe(F.col("_physical_batch"))).take(1), "Chunk filename / batch mismatch")
    raw = raw.drop("_physical_batch").persist(StorageLevel.MEMORY_AND_DISK)
    try:
        # Bind parsed row to its physical chunk and validate namespace/identity.
        source_meta = meta.select("batch_id", F.col("source_id").alias("_source"),
            F.col("source_file_id").alias("_file"), F.col("ingestion_mode").alias("_mode"))
        joined = raw.join(source_meta,"batch_id")
        canon = F.concat(F.lit('["'),F.col("source_id"),F.lit('","'),F.col("source_file_id"),
                         F.lit('",'),F.col("source_row_number").cast("string"),F.lit("]"))
        ok = F.col("source_id").eqNullSafe(F.col("_source")) & F.col("source_file_id").eqNullSafe(F.col("_file")) & \
            F.col("ingestion_mode").eqNullSafe(F.col("_mode")) & F.col("source_row_number").between(1,logical_records) & \
            F.col("event_id").eqNullSafe(F.sha2(canon,256)) & F.col("event_id").isNotNull() & \
            (F.col("source_error").isNull() | ((F.col("source_error")=="FIELD_COUNT") & F.col("raw_payload").isNotNull()))
        stats = joined.groupBy("batch_id").agg(F.count("*").alias("n"),F.countDistinct("event_id").alias("u"),
            F.sum(F.when(F.coalesce(ok,F.lit(False)),0).otherwise(1)).alias("bad")).collect()
        require({r.batch_id:r.n for r in stats}==expected and all(r.n==r.u and r.bad==0 for r in stats)
                and raw.count()==total and raw.select("event_id").distinct().count()==total,
                "Raw group count/identity mismatch")
        target = spark.table(EVENTS)
        prior = target.where(F.col("batch_id").isin(*bids))
        old_count = prior.count()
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
        totals={k:0 for k in ("input","valid","rejected","bronze_inserted","fact_inserted")}
        for i in range(0,len(ds),GROUP_CHUNKS):
            group=ds[i:i+GROUP_CHUNKS]
            bids=[d["batch_id"] for d in group]
            b=bulk_bronze(spark,group,stage["logical_records"])
            s=run_silver(spark,cfg,bids,bids[0])
            require(b["input"]==s["input"],"Bronze/Silver count mismatch")
            for k in ("input","valid","rejected","fact_inserted"): totals[k]+=s[k]
            totals["bronze_inserted"]+=b["inserted"]
            print("RANGE_GROUP "+json.dumps({"group":i//GROUP_CHUNKS+1,**b,"silver":s,"total":totals}),flush=True)
        require(totals["input"]==stage["selected_records"]==totals["valid"]+totals["rejected"],
                "Range totals differ")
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
