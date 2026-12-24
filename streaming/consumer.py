"""ETL14: Spark Structured Streaming Kafka -> Delta Bronze."""
import json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common.config_loader import cli_args,load_config
from common.spark_session import get_spark
from common.bronze import EVENT_FIELDS,RAW,ddl,require,assert_contract,register,manifest_row,ADVANCED
from replay_common import scope,descriptors,fixture_rows,RESERVED

def run(spark,cfg,run_id,s):
    from pyspark.sql import functions as F
    from functools import reduce
    from pyspark import StorageLevel
    schema=ddl([(n,t) for n,t in EVENT_FIELDS if n!="ingested_at"])
    target=s["target"];checkpoint=s["checkpoint"]
    def exists(path):
        p=spark._jvm.org.apache.hadoop.fs.Path(path)
        return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)
    def table(path):return spark.read.format("delta").load(path)
    def equal(a,b):
        return reduce(lambda x,y:x&y,[F.col(a+"."+k).eqNullSafe(F.col(b+"."+k)) for k in RAW])
    def save_quarantine(bad):
        q=s["quarantine"]
        rows=bad.select("topic","partition","offset","key","value").dropDuplicates(["topic","partition","offset"])
        if not exists(q+"/_delta_log"):
            rows.limit(0).write.format("delta").mode("errorifexists").save(q)
        rows.createOrReplaceTempView("_replay_bad")
        rows.sparkSession.sql(f"""MERGE INTO delta.`{q}` t USING _replay_bad s
          ON t.topic=s.topic AND t.partition=s.partition AND t.offset=s.offset
          WHEN NOT MATCHED THEN INSERT *""")
    if s["dev"]:
        spark.conf.set("spark.sql.shuffle.partitions","2")
        expected=spark.createDataFrame(fixture_rows(run_id),schema)
        if not exists(target+"/_delta_log"):
            (expected.limit(0).withColumn("ingested_at",F.lit(None).cast("timestamp"))
              .select(*[n for n,_ in EVENT_FIELDS]).write.format("delta").mode("errorifexists").save(target))
    else:
        assert_contract(spark,cfg)
        ds=descriptors(cfg)
        for d in ds:register(spark,cfg,d["batch_id"])
        expected=spark.read.schema(schema).option("mode","FAILFAST").json([d["chunk_uri"] for d in ds])
    expected=expected.select(*RAW).persist(StorageLevel.MEMORY_AND_DISK)
    total=expected.count()
    require(total==(6 if s["dev"] else RESERVED) and expected.select("event_id").distinct().count()==total,
            "Expected event identity/count mismatch")
    bids=[r["batch_id"] for r in expected.select("batch_id").distinct().collect()]
    before=table(target).where(F.col("batch_id").isin(*bids)).count()
    inserted_total=0;input_total=0
    def microbatch(df,epoch):
        nonlocal inserted_total,input_total
        raw=df.select("topic","partition","offset",F.col("key").cast("string").alias("key"),
                      F.col("value").cast("string").alias("value"))
        parsed=(raw.withColumn("parsed",F.from_json("value",schema))
             .select("topic","partition","offset","key","value","parsed.*").persist(StorageLevel.MEMORY_AND_DISK))
        try:
            n=parsed.count()
            if n==0:return
            match=(F.col("p.event_id")==F.col("e.event_id")) & equal("p","e")
            bad=parsed.alias("p").join(expected.alias("e"),match,"left_anti")
            if bad.take(1):
                save_quarantine(bad)
                raise ValueError("Malformed or out-of-scope Kafka event quarantined; checkpoint not advanced")
            unique=parsed.select(*RAW).dropDuplicates(["event_id"]).persist(StorageLevel.MEMORY_AND_DISK)
            try:
                u=unique.count()
                old=table(target)
                joined=unique.alias("s").join(old.alias("t"),F.col("s.event_id")==F.col("t.event_id"))
                require(not joined.where(~equal("s","t")|F.col("t.ingested_at").isNull()).take(1),
                        "Immutable event conflict")
                missing=unique.select("event_id").join(old.select("event_id"),"event_id","left_anti").count()
                if missing:
                    (unique.withColumn("ingested_at",F.current_timestamp())
                       .select(*[n for n,_ in EVENT_FIELDS]).createOrReplaceTempView("_replay_events"))
                    unique.sparkSession.sql(f"""MERGE INTO delta.`{target}` t USING _replay_events s
                        ON t.event_id=s.event_id WHEN NOT MATCHED THEN INSERT *""")
                confirmed=table(target).alias("t").join(unique.alias("s"),F.col("t.event_id")==F.col("s.event_id"))
                require(confirmed.count()==u and not confirmed.where(~equal("t","s")|
                       F.col("t.ingested_at").isNull()).take(1),"Microbatch reconcile failed")
                ranges=[r.asDict() for r in parsed.groupBy("partition").agg(
                    F.min("offset").alias("first"),F.max("offset").alias("last")).collect()]
                input_total+=n;inserted_total+=missing
                print("ETL14_BATCH "+json.dumps(dict(epoch=epoch,input=n,unique=u,inserted=missing,
                     duplicates=n-u,existing=u-missing,offsets_inclusive=ranges)),flush=True)
            finally:unique.unpersist()
        finally:parsed.unpersist()
    try:
        stream=(spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers",cfg["kafka"]["bootstrap_servers"])
          .option("subscribe",s["topic"]).option("startingOffsets","earliest")
          .option("failOnDataLoss","true")
          .option("maxOffsetsPerTrigger",int(cfg["kafka"]["max_offsets_per_trigger"]) if s["dev"] else 100000)
          .load())
        q=(stream.writeStream.foreachBatch(microbatch).option("checkpointLocation",checkpoint)
           .trigger(availableNow=True).start())
        q.awaitTermination()
        for p in q.recentProgress:
            print("ETL14_OFFSETS "+json.dumps(dict(batchId=p["batchId"],sources=p["sources"])),flush=True)
        actual=table(target).where(F.col("batch_id").isin(*bids))
        n=actual.count()
        require(n==actual.select("event_id").distinct().count() and
            not actual.select(*RAW).exceptAll(expected).take(1) and n==before+inserted_total,
            "Final Bronze reconciliation failed")
        if not s["dev"]:
            require(n==total and not expected.exceptAll(actual.select(*RAW)).take(1),"Incomplete replay")
            ids=",".join("'"+b+"'" for b in bids)
            spark.sql(f"""UPDATE bronze.ingestion_manifest SET status='BRONZE_READY',
                 completed_at=current_timestamp(),error_message=NULL
                 WHERE batch_id IN ({ids}) AND status IN ('PREPARED','FAILED')""")
            require(all(manifest_row(spark,b)["status"] in ADVANCED for b in bids),"Manifest status mismatch")
        print("ETL14_RESULT "+json.dumps(dict(scope=run_id,topic=s["topic"],checkpoint=checkpoint,
              target=target,input=input_total,before=before,inserted=inserted_total,after=n,unique=n,
              expected_total=total,manifest_committed=not s["dev"],spark_app_id=spark.sparkContext.applicationId)),flush=True)
        print("ETL14_PASS",flush=True)
    finally:expected.unpersist()

def main():
    args=cli_args(__doc__);cfg=load_config(args.config);s=scope(cfg,args.batch_id)
    spark=get_spark(cfg,"clickflow-etl14-"+args.batch_id)
    try:run(spark,cfg,args.batch_id,s)
    finally:spark.stop()

if __name__=="__main__":main()
