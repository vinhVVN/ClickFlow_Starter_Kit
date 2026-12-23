"""ETL10 Fast Resume V3.1: state-aware Delta recovery, scoped MERGE tuning.
Existing contracts, IDs, paths, manifests and route/audit semantics unchanged.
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
from resume_v3_state import make_schedule, exact_stats_ok, matched_counts
from common.silver_clean import classify, split
from data_quality import (QUARANTINE, METRICS, assert_target, build_metrics)
from clean_events import FACT, PROGRESS, READY, update_progress
from pathlib import Path

MANIFEST = "bronze.ingestion_manifest"
EVENTS = "bronze.events"
GROUP_CHUNKS = 12  # at most 600k rows; not a Spark partition count
MERGE_FROM = date(2019, 12, 1)
MERGE_SHUFFLE_PARTITIONS = 24


def merge_partitions_for(stage):
    """Only new Cosmetics routes starting December 2019 or later."""
    if (stage["source_id"] == "cosmetics"
            and stage["mode"] in ("historical", "incremental")
            and date.fromisoformat(stage["range"][0]) >= MERGE_FROM):
        return MERGE_SHUFFLE_PARTITIONS
    return None


def tuned_merge(spark, table, view, keys, merge_partitions=None):
    """Keep global insert-only key semantics; tune only large table MERGEs.
    No extra Spark action, no table/manifest mutation beyond the original MERGE.
    Restore the route setting before reconciliation or any subsequent operation.
    """
    cond = " AND ".join("t."+k+"=s."+k for k in keys)
    sql = f"MERGE INTO {table} t USING {view} s ON {cond} WHEN NOT MATCHED THEN INSERT *"
    if merge_partitions is None:
        spark.sql(sql)
        return
    key = "spark.sql.shuffle.partitions"
    previous = spark.conf.get(key)
    chosen = str(merge_partitions) if table in (EVENTS, FACT) else previous
    started = monotonic()
    print("FAST_MERGE_START "+json.dumps({"table":table, "shuffle_partitions":int(chosen),
          "previous_shuffle_partitions":int(previous)}),flush=True)
    try:
        if chosen != previous:
            spark.conf.set(key, chosen)
        spark.sql(sql)
    finally:
        if chosen != previous:
            spark.conf.set(key, previous)
    print("FAST_MERGE_DONE "+json.dumps({"table":table, "shuffle_partitions":int(chosen),
          "seconds":round(monotonic()-started,2)}),flush=True)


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


def step_done(layer, step, started):
    print("FAST_STEP " + json.dumps({"layer": layer, "step": step,
          "seconds": round(monotonic()-started, 2)}), flush=True)


def scope(spark, table, bids):
    return spark.table(table).where(F.col("batch_id").isin(*bids))


def scoped_counts(spark, table, bids):
    return {r.batch_id: r.n for r in scope(spark, table, bids)
            .groupBy("batch_id").agg(F.count("*").alias("n")).collect()}


def join_condition(keys):
    return reduce(lambda a,b:a&b,
                  [F.col("s."+k) == F.col("t."+k) for k in keys])


def payload_equal(fields):
    return reduce(lambda a,b:a&b,
                  [F.col("s."+k).eqNullSafe(F.col("t."+k)) for k in fields])


def match_stats(expected, target, keys, time_col, kind):
    """Global left join: detect conflicting payload/owner and duplicate targets.
    Every expected key is proven unique before this helper is called.
    """
    fields = expected.columns
    t = target.select(*dict.fromkeys(fields + [time_col])).alias("t")
    s = expected.alias("s")
    present = F.col("t."+keys[0]).isNotNull()
    equal = payload_equal(fields)
    return s.join(t, join_condition(keys), "left").groupBy(
        F.col("s.batch_id").alias("batch_id")).agg(
        F.count("*").alias("n"),
        F.sum(F.when(present,1).otherwise(0)).alias("matched"),
        F.sum(F.when(present & (~equal | F.col("t."+time_col).isNull()),1)
              .otherwise(0)).alias("bad")).withColumn("kind", F.lit(kind))


def exact_stats(expected, persisted, keys, time_col, kind):
    """One scoped full-outer join proves both directions and multiplicity.
    Compare all expected values null-safely rather than a lossy row hash.
    Generated timestamps are required non-null, not equal to a new timestamp.
    """
    fields = expected.columns
    t = persisted.select(*dict.fromkeys(fields + [time_col])).alias("t")
    s = expected.alias("s")
    bad = (F.col("s."+keys[0]).isNull() | F.col("t."+keys[0]).isNull() |
           ~payload_equal(fields) | F.col("t."+time_col).isNull())
    return s.join(t, join_condition(keys), "full_outer").groupBy(
        F.coalesce(F.col("s.batch_id"), F.col("t.batch_id")).alias("batch_id")).agg(
        F.count("*").alias("n"),
        F.sum(F.when(bad,1).otherwise(0)).alias("bad")).withColumn("kind", F.lit(kind))


def union_frames(frames):
    require(bool(frames), "No reconciliation frames")
    return reduce(lambda a,b:a.unionByName(b), frames)


def validate_raw(raw, descriptors, logical_records, persisted=False):
    """Original V2 namespace, row identity, exact count and uniqueness checks."""
    expected = {d["batch_id"]:d["record_count"] for d in descriptors}
    spark = raw.sparkSession
    source_meta = spark.createDataFrame(
        [(d["batch_id"],d["source_id"],d["source_file_id"],d["ingestion_mode"])
         for d in descriptors],
        "batch_id string, _source string, _file string, _mode string")
    joined = raw.join(F.broadcast(source_meta),"batch_id","left")
    canon = F.concat(F.lit('["'),F.col("source_id"),F.lit('","'),F.col("source_file_id"),
                     F.lit('",'),F.col("source_row_number").cast("string"),F.lit("]"))
    ok = F.col("_source").isNotNull() & \
         F.col("source_id").eqNullSafe(F.col("_source")) & \
         F.col("source_file_id").eqNullSafe(F.col("_file")) & \
         F.col("ingestion_mode").eqNullSafe(F.col("_mode")) & \
         F.col("source_row_number").between(1,logical_records) & \
         F.col("event_id").isNotNull() & F.col("event_id").eqNullSafe(F.sha2(canon,256)) & \
         (F.col("source_error").isNull() | ((F.col("source_error")=="FIELD_COUNT") &
                                              F.col("raw_payload").isNotNull()))
    if persisted:
        ok = ok & F.col("ingested_at").isNotNull()
    else:
        ok = ok & F.col("batch_id").eqNullSafe(F.col("_physical_batch"))
    stats = joined.groupBy("batch_id").agg(F.count("*").alias("n"),
        F.countDistinct("event_id").alias("u"),
        F.sum(F.when(F.coalesce(ok,F.lit(False)),0).otherwise(1)).alias("bad")).collect()
    require({r.batch_id:r.n for r in stats}==expected and len(stats)==len(expected)
            and all(r.n==r.u and r.bad==0 for r in stats), "Bronze count/identity mismatch")
    if len(descriptors)>1:
        require(raw.select("event_id").distinct().count()==sum(expected.values()),
                "Bronze cross-batch duplicate")


def require_bronze_ready(spark, ds):
    bids = [d["batch_id"] for d in ds]
    expected = {d["batch_id"]:d for d in ds}
    ms = scope(spark, MANIFEST, bids).collect()
    require(len(ms)==len(bids) and {r.batch_id for r in ms}==set(bids),
            "Missing/duplicate manifest")
    for r in ms:
        d = expected[r.batch_id]
        require(r.status=="BRONZE_READY" and all(
            r[k]==(date.fromisoformat(d[k]) if k=="event_date" and d[k] else d[k])
            for k in IMMUTABLE), "Expected immutable BRONZE_READY manifest")


def bulk_bronze(spark, descriptors, logical_records, route_snapshot, fresh=False, merge_partitions=None):
    bids = [d["batch_id"] for d in descriptors]
    expected = {d["batch_id"]:d["record_count"] for d in descriptors}
    total = sum(expected.values())
    def manifest_tuple(d):
        return tuple(date.fromisoformat(d[k]) if k=="event_date" and d[k] else d[k] for k in IMMUTABLE)
    t = monotonic()
    meta = spark.createDataFrame([manifest_tuple(d) for d in descriptors], ddl(MANIFEST_FIELDS[:11]))
    # Main validated the immutable route snapshot once. Groups are disjoint
    # and only this writer may mutate the route, so no redundant per-group
    # manifest scan before the later verified transition.
    old = {b:route_snapshot[b] for b in bids if b in route_snapshot}
    for d in descriptors:
        if d["batch_id"] in old:
            r = old[d["batch_id"]]
            require(tuple(r[k] for k in IMMUTABLE)==manifest_tuple(d)
                    and r["status"] in STATUSES and r["status"] not in ADVANCED,
                    "Immutable manifest conflict / batch already advanced")
    require(not fresh or not old, "Fresh batch unexpectedly registered")
    step_done("bronze","manifest_read",t)
    # Keep all immutable byte checks; HDFS storage may have corrupt replicas.
    t = monotonic()
    paths = [d["chunk_uri"] for d in descriptors]
    hashes = spark.read.format("binaryFile").load(paths).select(
        F.regexp_extract("path",r"/([^/]+)\.jsonl\.gz$",1).alias("batch_id"),
        "length",F.sha2("content",256).alias("sha")).collect()
    require(len(hashes)==len(bids) and
        {r.batch_id:(r.length,r.sha) for r in hashes}==
        {d["batch_id"]:(d["chunk_bytes"],d["chunk_checksum"]) for d in descriptors},
        "HDFS chunk byte checksum mismatch")
    step_done("bronze","chunk_sha256",t)
    if len(old)<len(bids):
        t=monotonic()
        meta.withColumn("status",F.lit("PREPARED")).withColumn("created_at",F.current_timestamp()) \
            .withColumn("completed_at",F.lit(None).cast("timestamp")) \
            .withColumn("error_message",F.lit(None).cast("string")).createOrReplaceTempView("range_manifest")
        try:
            spark.sql(f"MERGE INTO {MANIFEST} t USING range_manifest s ON t.batch_id=s.batch_id WHEN NOT MATCHED THEN INSERT *")
        finally:
            spark.catalog.dropTempView("range_manifest")
        step_done("bronze","manifest_prepare",t)
    raw = spark.read.schema(ddl([(n,t) for n,t in EVENT_FIELDS if n!="ingested_at"])) \
        .option("mode","FAILFAST").json(paths)
    raw = raw.withColumn("_physical_batch",F.regexp_extract(F.input_file_name(),r"/([^/]+)\.jsonl\.gz$",1))
    raw = raw.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        t=monotonic()
        validate_raw(raw,descriptors,logical_records)
        step_done("bronze","staged_identity",t)
        t=monotonic()
        # Keep target key checks global (a wrong batch owner must not be masked).
        prior = scoped_counts(spark,EVENTS,bids)
        old_count = sum(prior.values())
        if fresh:
            require(old_count==0,"Unexpected orphan Bronze rows")
            added=total
        else:
            rows=match_stats(raw.select(*RAW),spark.table(EVENTS),
                             ["event_id"],"ingested_at","bronze").collect()
            found=matched_counts([(r.batch_id,r.n,r.matched,r.bad) for r in rows],
                                 expected,prior)
            added=total-sum(found.values())
            require(old_count+added==total,"Existing duplicates or missing batch ownership")
        step_done("bronze","existing_reconcile",t)
        if added:
            t=monotonic()
            raw.withColumn("ingested_at",F.current_timestamp()).select(*[n for n,_ in EVENT_FIELDS]) \
                .createOrReplaceTempView("range_events")
            try:
                tuned_merge(spark,EVENTS,"range_events",["event_id"],merge_partitions)
            finally:
                spark.catalog.dropTempView("range_events")
            step_done("bronze","merge",t)
            t=monotonic()
            after=scope(spark,EVENTS,bids)
            if fresh:
                counts=after.groupBy("batch_id").agg(F.count("*").alias("n"),
                    F.countDistinct("event_id").alias("u"),
                    F.sum(F.when(F.col("ingested_at").isNull(),1).otherwise(0)).alias("bad")).collect()
                require(len(counts)==len(expected) and {r.batch_id:r.n for r in counts}==expected
                        and all(r.n==r.u and r.bad==0 for r in counts),"Bronze persisted counts differ")
            else:
                counts=exact_stats(raw.select(*RAW),after,["event_id"],"ingested_at","bronze").collect()
                require(exact_stats_ok([(r.batch_id,r.n,r.bad) for r in counts],expected),
                        "Bronze persisted exact payload mismatch")
            step_done("bronze","persisted_reconcile",t)
        else:
            # Identical staged rows were proven by global match + scoped counts.
            # No Bronze mutation occurred. No re-read or second comparison needed.
            print("FAST_BRONZE_REUSE "+json.dumps({"chunks":len(bids),"records":total}),flush=True)
        t=monotonic()
        ids=",".join("'"+b+"'" for b in bids)
        spark.sql(f"""UPDATE {MANIFEST} SET status='BRONZE_READY', completed_at=current_timestamp(),
                       error_message=NULL WHERE batch_id IN ({ids}) AND status IN ('PREPARED','FAILED')""")
        require_bronze_ready(spark,descriptors)
        step_done("bronze","manifest_commit",t)
        return {"input":total,"before":old_count,"inserted":added,"after":total}
    finally:
        raw.unpersist()


def reuse_bronze(spark, ds, logical_records):
    """BRONZE_READY is a prior durable commit, not a PREPARED state.
    Under the single-writer/immutable Bronze contract, do not reread staging.
    Fail closed if a persisted count, namespace, ingestion timestamp or ID differs.
    """
    t=monotonic()
    require_bronze_ready(spark,ds)
    raw=scope(spark,EVENTS,[d["batch_id"] for d in ds]).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        validate_raw(raw,ds,logical_records,persisted=True)
    finally:
        raw.unpersist()
    total=sum(d["record_count"] for d in ds)
    print("FAST_BRONZE_REUSE "+json.dumps({"chunks":len(ds),"records":total}),flush=True)
    step_done("bronze","ready_verify",t)
    return {"input":total,"before":total,"inserted":0,"after":total}


def resume_silver(spark, ds, fresh=False, merge_partitions=None):
    """Unified optimized Silver path; exact retry checks, bounded metadata,
    immutable insert-only writes. No preview/show and no repeated classify().
    """
    bids=[d["batch_id"] for d in ds]
    expected={d["batch_id"]:d["record_count"] for d in ds}
    raw=scope(spark,EVENTS,bids)
    c=classify(raw).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        t=monotonic()
        valid,rejected=split(c)
        wide,_=build_metrics(c)
        rows=wide.collect()
        require(len(rows)==len(expected) and {r.batch_id:r.input_records for r in rows}==expected
                and all(r.input_records==r.VALID_EVENTS+r.REJECTED_EVENTS for r in rows),
                "DQ per-batch reconciliation failed")
        expected_v={r.batch_id:r.VALID_EVENTS for r in rows}
        expected_q={r.batch_id:r.REJECTED_EVENTS for r in rows}
        v,q=sum(expected_v.values()),sum(expected_q.values())
        rule_names=[n for n in wide.columns if n not in ("batch_id","source_id","input_records")]
        require(len(rule_names)==12,"Expected 12 DQ rules")
        metric_records=[(r.batch_id,r.source_id,name,r.input_records,r[name])
                        for r in rows for name in rule_names]
        metrics=spark.createDataFrame(metric_records,
            "batch_id string, source_id string, rule_name string, input_records long, affected_records long")
        if q:
            require(not rejected.where(F.col("reason").isNull() |
                (F.length("reason")==0) | F.col("raw_payload").isNull()).take(1),
                "Quarantine reason/payload missing")
        step_done("silver","classify_dq",t)
        # Expected fact timestamps already originate from immutable Bronze.
        specs=[
            ("quarantine",QUARANTINE,rejected,["event_id"],"observed_at",expected_q),
            ("metric",METRICS,metrics,["batch_id","rule_name"],"measured_at",{b:12 for b in bids}),
            ("fact",FACT,valid,["event_id"],"ingested_at",expected_v),
        ]
        want={(kind,b):n for kind,_,_,_,_,counts in specs for b,n in counts.items() if n}
        t=monotonic()
        before={}
        if fresh:
            existing=union_frames([scope(spark,table,bids).select("batch_id").limit(1)
                                   for _,table,_,_,_,_ in specs])
            require(not existing.take(1),"Unexpected orphan Silver/DQ output in fresh batch")
        else:
            # One grouped action for existing scoped rows in all three outputs.
            current=union_frames([scope(spark,table,bids).groupBy("batch_id")
                     .agg(F.count("*").alias("n")).withColumn("kind",F.lit(kind))
                     for kind,table,_,_,_,_ in specs]).collect()
            scoped={(r.kind,r.batch_id):r.n for r in current}
            require(len(scoped)==len(current),"Duplicate scoped reconciliation stats")
            # One global match action for all expected outputs. Zero-output kinds
            # cannot contain scoped rows. Compare payload exactly, all keys global.
            checks=[match_stats(df,spark.table(table),keys,ts,kind)
                    for kind,table,df,keys,ts,counts in specs if sum(counts.values())]
            found=union_frames(checks).collect()
            before=matched_counts([((r.kind,r.batch_id),r.n,r.matched,r.bad)
                                   for r in found],want,scoped)
        # Preserve the V2 strict recovery cross-table check. The normal
        # fresh path retains V2's scope orphan guard + deterministic split +
        # global insert-only key MERGE and final exact-ID audit.
        if not fresh:
            opposite=[]
            if v:
                opposite.append(spark.table(QUARANTINE).select("event_id").join(
                    valid.select("event_id"),"event_id","left_semi").limit(1))
            if q:
                opposite.append(spark.table(FACT).select("event_id").join(
                    rejected.select("event_id"),"event_id","left_semi").limit(1))
            if opposite:
                require(not union_frames(opposite).take(1),"Event in wrong Silver/DQ output")
        step_done("silver","existing_reconcile",t)
        t=monotonic()
        changed=[]
        insert_counts={}
        for kind,table,df,keys,ts,counts in specs:
            missing=sum(n-before.get((kind,b),0) for b,n in counts.items())
            require(missing>=0,"Negative missing output")
            insert_counts[kind]=missing
            if not missing:
                continue
            if kind!="fact":
                df=df.withColumn(ts,F.current_timestamp())
            view="_fast_"+table.split(".")[-1]
            df.createOrReplaceTempView(view)
            try:
                tuned_merge(spark,table,view,keys,merge_partitions)
            finally:
                spark.catalog.dropTempView(view)
            changed.append(kind)
        step_done("silver","merge",t)
        t=monotonic()
        if fresh:
            # Normal path: counts/unique IDs/timestamps for fact + quarantine.
            # The small 12-rule metric table is compared exactly in the SAME
            # Spark action, not a second collect.
            checks=[]
            for kind,table,df,keys,ts,_ in specs:
                saved=scope(spark,table,bids)
                if kind=="metric":
                    checks.append(exact_stats(df,saved,keys,ts,kind)
                                  .select("batch_id","n","bad","kind"))
                else:
                    checks.append(saved.groupBy("batch_id").agg(
                        F.count("*").alias("n"),F.countDistinct(*keys).alias("u"),
                        F.sum(F.when(F.col(ts).isNull(),1).otherwise(0)).alias("bad"))
                        .withColumn("bad",F.col("bad")+F.when(F.col("n")!=F.col("u"),1).otherwise(0))
                        .withColumn("kind",F.lit(kind)).select("batch_id","n","bad","kind"))
            stat=union_frames(checks).collect()
            require(exact_stats_ok([((r.kind,r.batch_id),r.n,r.bad) for r in stat],want),
                    "Persisted Silver/DQ counts, keys or metric values mismatch")
        elif changed:
            # Only tables that changed need rechecking. Other tables were proven
            # exact before and were not mutated. One exact scoped action.
            checks=[exact_stats(df,scope(spark,table,bids),keys,ts,kind)
                    for kind,table,df,keys,ts,_ in specs if kind in changed]
            stat=union_frames(checks).collect()
            want_changed={key:n for key,n in want.items() if key[0] in changed}
            require(exact_stats_ok([((r.kind,r.batch_id),r.n,r.bad) for r in stat],want_changed),
                    "Persisted Silver/DQ exact output mismatch")
        step_done("silver","persisted_reconcile",t)
        print(f"ETL07_DONE input={v+q} valid={v} rejected={q}",flush=True)
        print(f"ETL08_DONE quarantine={q} metrics={len(metric_records)}",flush=True)
        t=monotonic()
        ids=",".join("'"+b+"'" for b in bids)
        spark.sql(f"""UPDATE {MANIFEST} SET status='SILVER_READY',
                       completed_at=current_timestamp(), error_message=NULL
                       WHERE batch_id IN ({ids}) AND status='BRONZE_READY'""")
        states=scope(spark,MANIFEST,bids).select("batch_id","status").collect()
        require(len(states)==len(bids) and {r.batch_id:r.status for r in states}
                =={b:"SILVER_READY" for b in bids},"Manifest transition failed")
        step_done("silver","manifest_commit",t)
        print(f"ETL09_DONE fact={v} inserted={insert_counts['fact']} unique={v}",flush=True)
        return {"input":v+q,"valid":v,"rejected":q,"fact_inserted":insert_counts["fact"]}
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
        merge_partitions = merge_partitions_for(stage)
        if merge_partitions is not None:
            print("FAST_MERGE_CONFIG "+json.dumps({"version":"3.1",
                  "range":stage["range"],"route_shuffle_partitions":12,
                  "event_merge_shuffle_partitions":merge_partitions}),flush=True)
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
        skipped, groups = make_schedule(ds, old, READY, GROUP_CHUNKS)
        print("FAST_RESUME "+json.dumps({"version":3.1 if merge_partitions is not None else 3,
              "skip_committed":len(skipped),"pending":len(ds)-len(skipped),
              "skip_records":sum(d["record_count"] for d in skipped),
              "group_chunks":GROUP_CHUNKS,
              "paths":{p:sum(len(g) for k,g in groups if k==p)
                       for p in ("bronze-ready","strict-retry","fresh")}}),flush=True)
        for number,(path,group) in enumerate(groups,1):
            tgroup=monotonic()
            print("FAST_GROUP_START "+json.dumps({"group":number,"groups_total":len(groups),
                  "chunks":len(group),"records":sum(d["record_count"] for d in group),
                  "path":path}),flush=True)
            fresh=path=="fresh"
            if path=="bronze-ready":
                b=reuse_bronze(spark,group,stage["logical_records"])
            else:
                b=bulk_bronze(spark,group,stage["logical_records"],old,fresh=fresh,
                              merge_partitions=merge_partitions)
            print("FAST_BRONZE_DONE "+json.dumps({"group":number,**b}),flush=True)
            s=resume_silver(spark,group,fresh=fresh,merge_partitions=merge_partitions)
            require(b["input"]==s["input"],"Bronze/Silver count mismatch")
            inserted["bronze_inserted"]+=b["inserted"]
            inserted["fact_inserted"]+=s["fact_inserted"]
            print("RANGE_GROUP "+json.dumps({"group":number,**b,"silver":s,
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
