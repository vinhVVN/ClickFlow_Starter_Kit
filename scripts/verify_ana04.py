"""Standalone ANA03 contract and ANA04 Spark verifier. Only uses an isolated local warehouse."""
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
from common.identity import session_key
from pipelines.sessions.reconstruct_sessions import prepare, ordered_events, session_frame, inspect_batch, validate
from pyspark.sql import SparkSession, functions as F
from reference_logic import events, funnel


def check(ok, message):
    if not ok:
        raise AssertionError(message)
    print("PASS", message, flush=True)


def verify(s, tmp):
    spec = json.loads((ROOT/"contracts/tables.json").read_text())["tables"]
    ddl = (ROOT/"contracts/create_tables.sql").read_text()
    for stmt in ddl.replace("${ROOT}", tmp.as_uri()).split(";"):
        if stmt.strip():
            s.sql(stmt)
    owned = [k for k,v in spec.items() if v["owner"] == "TV3"]

    def matches(df, name):
        return [(k, t.upper()) for k,t in df.dtypes] == [(c["name"],c["type"]) for c in spec[name]["columns"]]

    check(len(owned)==9 and all(matches(s.table(k),k) for k in owned), "ANA03 9/9 TV3 Delta schemas")
    check(all(matches(s.table(k.replace("gold.","gold.v_")),k) for k in owned
              if k.startswith("gold.")), "6 published view schemas")
    sample = json.loads((ROOT/"results/etl04/etl04_fixture_sample.json").read_text())
    rows = sample["rows"]
    # JSON strings preserve identifiers and decimals until Spark casts them to the contract.
    def frame(data):
        path = tmp / "fixture.json"
        path.write_text(json.dumps(data))
        return s.read.option("multiLine",True).json(str(path)).select(*[
            F.col(c["name"]).cast(c["type"]).alias(c["name"]) for c in spec["silver.fact_events"]["columns"]])

    def insert(df, name):
        df.write.mode("append").insertInto("silver."+name)

    insert(frame(rows), "fact_events")
    s.sql("""INSERT INTO silver.source_progress SELECT source_id, timestamp'2019-10-03 00:00:00',
        timestamp'2019-10-04 00:00:00', timestamp'2019-10-04 00:01:00'
        FROM silver.fact_events GROUP BY source_id""")
    progress = s.table("silver.source_progress")
    raw = s.table("silver.fact_events")
    base = prepare(raw)
    ordered = ordered_events(base).cache()
    expected = {x["event_id"]:x["session_key_for_TV3"] for x in sample["identity_examples"]}
    small = ordered.select("event_id","session_key","product_key","event_type","event_time").collect()
    check(len(small)==10 and {e.event_id:e.session_key for e in small}==expected, "10/10 canonical ETL04 keys")
    check(len({(e.session_key,e.product_key) for e in small})==5, "5 session-product pairs")
    def oracle(records):
        return funnel([dict(event_id=e.event_id,session_key=e.session_key,product_key=e.product_key,
                            event_type=e.event_type,ts=e.event_time) for e in records])
    check(oracle(small)==sample["reference_funnel_expected"]["initial"],"reference oracle 4/3/1 and 2 abandoned")
    summary = session_frame(ordered,progress,"test")
    check(matches(summary,"silver.fact_sessions"),"17 fields in contract order and types")
    initial = {r.user_key:r for r in summary.collect()}
    check(len(initial)==4 and all(r.is_finalized and not r.is_censored for r in initial.values())
          and sum(r.event_count for r in initial.values())==10 and initial["cosmetics:1"].remove_count==1
          and initial["multi_category:1"].duration_seconds==120,"4 finalized sessions, counts, duration, source isolation")
    report = inspect_batch(s, rows[0]["batch_id"])
    check(report["batch_events"]==7 and report["touched_sessions"]==3 and report["transitions"]==4,
          "read by batch, three sessions and four transitions")
    bounds = s.sql("""SELECT 'multi_category' source_id, timestamp'2019-10-03 07:30:00' coverage_start,
                       timestamp'2019-10-03 08:32:00' complete_through""")
    state = {r.user_key:r.is_finalized for r in session_frame(ordered,bounds,"test").collect()}
    check(state=={"multi_category:1":True,"multi_category:2":False,"multi_category:3":False,
                  "cosmetics:1":False},"exact 30min boundary, insufficient and missing coverage")
    left = bounds.withColumn("coverage_start",F.expr("coverage_start + INTERVAL 1 SECOND"))
    check(not session_frame(ordered,left,"test").where("is_finalized").count(),"left boundary +1s censored")
    try:
        validate(base.unionByName(base.limit(1)),progress)
    except ValueError as e:
        check("Duplicate event_id" in str(e),"rejected duplicate Silver event_id")
    else:
        raise AssertionError("duplicate accepted")
    edge = [dict(rows[0],event_id=str(i),event_time="2019-10-03T08:0"+str(i//2)+":00+00:00",
                 user_session="  Đỗ🚀\t" if i!=3 else " ",session_missing=i==3) for i in range(4)]
    edge[1]["event_type"]="cart"
    ef = ordered_events(prepare(frame(edge)))
    fixture = sorted(ef.select("session_key","event_position","tie_size","transition_valid").collect(),
                     key=lambda r:r.event_position)
    check(len(fixture)==3 and all(x.session_key==session_key("multi_category",1,"Đỗ🚀")
          and not x.transition_valid for x in fixture) and fixture[0].tie_size==2,
          "Unicode, blank session, tie and adjacency excluded")
    ordered.unpersist()
    late = events(ROOT/"tests/fixtures/late_multi.csv","multi_category")[0]
    insert(frame([dict(rows[4],event_id=late["event_id"],event_type="purchase",
                       event_time=late["ts"].isoformat(),batch_id="late_test")]),"fact_events")
    result = inspect_batch(s,"late_test")
    check(result["batch_events"]==1 and result["history_events"]==3 and result["touched_sessions"]==1,
          "E11 brings back both old events from S2")
    check(inspect_batch(s,"late_test")==result,"same batch retry, read only")
    refreshed = prepare(s.table("silver.fact_events"))
    full = ordered_events(refreshed)
    check(oracle(full.collect())==sample["reference_funnel_expected"]["after_late"],
          "reference oracle after E11 4/3/2 and 1 abandoned")
    changed = session_frame(ordered_events(refreshed,"late_test"),progress,"late_test").first()
    rebuilt = session_frame(full,progress,"late_test").collect()
    check(len(rebuilt)==4 and changed in rebuilt and changed.user_key=="multi_category:2"
          and changed.duration_seconds==360 and changed.purchase_count==1,"affected S2 matches full rebuild")
    check(s.table("silver.fact_sessions").count()==0,"ANA04 did not publish ANA05 data")


if __name__=="__main__":
    with tempfile.TemporaryDirectory(prefix="clickflow_tv3_") as folder:
        path = Path(folder)
        spark = (SparkSession.builder.master("local[2]").appName("ana04-fixture")
                 .config("spark.sql.catalogImplementation","in-memory")
                 .config("spark.sql.warehouse.dir",(path/"warehouse").as_uri())
                 .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","2")
                 .config("spark.databricks.delta.snapshotPartitions","2").getOrCreate())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            if not spark.sparkContext.master.startswith("local[") or spark.catalog.listTables("default"):
                raise RuntimeError("Requires an isolated local process")
            verify(spark,path)
        finally:
            spark.stop()
