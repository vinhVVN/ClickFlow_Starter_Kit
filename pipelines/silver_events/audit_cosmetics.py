"""Read-only reconciliation of preserved Nov-01 and completed five-month routes."""
import json
from pathlib import Path
from pyspark.sql import functions as F
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import require, assert_contract
from common.identity import batch_id

ROOT=Path(__file__).resolve().parents[2]

def metadata(spark,path):
    return json.loads(spark.read.text(path,wholetext=True).first().value)

def main():
    args=cli_args(__doc__);mode=args.batch_id
    require(mode in ("legacy","historical","incremental"),"Invalid audit scope")
    cfg=load_config(args.config)
    plan=json.loads((ROOT/"configs/phase3_cosmetics.json").read_text())
    root=cfg["storage"]["root"].rstrip("/")+"/staging/_phase3_cosmetics_v2"
    spark=get_spark(cfg,"clickflow-cosmetics-audit-"+mode)
    try:
        spark.sparkContext.setLogLevel("WARN")
        require(spark.sparkContext.master=="yarn","Expected YARN")
        assert_contract(spark,cfg)
        nov=plan["months"][1]
        legacy={batch_id("cosmetics",nov["expected_sha256"],"2019-11-01",i):n
                for i,n in enumerate((50000,50000,19114))}
        expected=[(b,"2019-Nov.csv",nov["expected_sha256"],n) for b,n in legacy.items()]
        raw_total=None;staged_replay=None
        if mode!="legacy":
            raw_total=0;staged_replay=0
            for m in plan["months"]:
                inv=metadata(spark,root+"/inventory/"+m["file"]+".json")
                require(inv["routes"]==m["routes"] and sum(inv["route_records"].values())==inv["logical_records"],
                        "Inventory differs from plan")
                raw_total+=inv["logical_records"]
                if m["file"]=="2019-Nov.csv":
                    require(inv["sha256"]==nov["expected_sha256"] and inv["legacy_batches"]==legacy,
                            "Legacy batch layout changed")
                for r in m["routes"]:
                    if r["mode"]=="legacy":continue
                    marker=metadata(spark,root+"/ready/"+r["id"]+".json")
                    require(marker["records"]==inv["route_records"][r["id"]] and
                            marker["source_file_id"]==inv["sha256"] and
                            marker["mode"]==r["mode"] and marker["range"]==[r["from"],r["to"]] and
                            sum(marker["batches"].values())==marker["records"],"Route/inventory mismatch")
                    if r["mode"]=="replay":staged_replay+=marker["records"];continue
                    if r["mode"]=="incremental" and mode=="historical":continue
                    require(metadata(spark,root+"/done/"+r["id"]+".json")==marker,"Incomplete route")
                    expected.extend((b,m["file"],inv["sha256"],n) for b,n in marker["batches"].items())
        require(len(expected)==len({x[0] for x in expected}),"Overlapping expected batches")
        target_n={b:n for b,_,_,n in expected}
        expected_file={b:f for b,_,f,_ in expected}
        meta=spark.createDataFrame(expected,"batch_id string, month string, expected_file_id string, expected_records long")
        bids=list(target_n)
        mani=spark.table("bronze.ingestion_manifest").where("source_id='cosmetics'")
        chosen=mani.where(F.col("batch_id").isin(*bids))
        actual=chosen.select("batch_id","source_file_id","record_count","status").collect()
        require(len(actual)==len(expected) and all(r.record_count==target_n[r.batch_id] and
                r.source_file_id==expected_file[r.batch_id] and r.status in ("SILVER_READY","PUBLISHED") for r in actual),
                "Manifest mismatch or not Silver-ready")
        bronze=spark.table("bronze.events").where("source_id='cosmetics'").where(F.col("batch_id").isin(*bids))
        fact=spark.table("silver.fact_events").where("source_id='cosmetics'").where(F.col("batch_id").isin(*bids))
        quarantine=spark.table("silver.quarantine_events").where("source_id='cosmetics'").where(F.col("batch_id").isin(*bids))
        # Verify exact ID partition, not just aggregate counts.
        b=bronze.select("batch_id","event_id")
        v=fact.select("batch_id","event_id")
        q=quarantine.select("batch_id","event_id")
        n=sum(target_n.values())
        stats=b.groupBy("batch_id").agg(F.count("*").alias("n"),F.countDistinct("event_id").alias("u")).collect()
        require({r.batch_id:r.n for r in stats}==target_n and all(r.n==r.u for r in stats)
                and b.select("event_id").distinct().count()==n,"Bronze counts/identity differ")
        output=v.unionByName(q)
        require(not b.exceptAll(output).take(1) and not output.exceptAll(b).take(1),
                "Silver/Quarantine not an exact partition of Bronze event IDs")
        valid,rejected=v.count(),q.count()
        require(valid+rejected==n,"Count reconciliation failed")
        if mode=="legacy":
            require(valid==119114 and rejected==0,"Existing Nov-01 Silver changed")
            # Initial run must contain only the known prior day. Allow a v2 retry
            # after v2 markers exist, with full reconciliation at the final gate.
            ready_path=spark._jvm.org.apache.hadoop.fs.Path(root+"/ready")
            fs=ready_path.getFileSystem(spark._jsc.hadoopConfiguration())
            if not fs.exists(ready_path):
                for table in ("bronze.events","bronze.ingestion_manifest","silver.fact_events","silver.quarantine_events"):
                    extra=spark.table(table).where("source_id='cosmetics'").where(
                        F.col("batch_id").isNull() | ~F.col("batch_id").isin(*bids))
                    require(not extra.take(1),"Unexpected existing cosmetics data: "+table)

        else:
            # Reject hidden/overlapping cosmetics records outside approved processed ranges.
            for table in ("bronze.events","silver.fact_events","silver.quarantine_events","bronze.ingestion_manifest"):
                extra=spark.table(table).where("source_id='cosmetics'").where(
                    F.col("batch_id").isNull() | ~F.col("batch_id").isin(*bids))
                require(not extra.take(1),"Unapproved cosmetics rows in "+table)
            lo="2019-10-01";hi="2020-02-25" if mode=="historical" else "2020-02-28"
            p=spark.table("silver.source_progress").where("source_id='cosmetics'").select(
                F.date_format("coverage_start","yyyy-MM-dd").alias("lo"),
                F.date_format("complete_through","yyyy-MM-dd").alias("hi")).collect()
            require(len(p)==1 and p[0].lo==lo and p[0].hi==hi,"Coverage differs from plan")
            if mode=="incremental":require(n+staged_replay==raw_total,"Five-month raw vs loaded+replay mismatch")
        print("=== MONTHLY INPUT / SILVER / QUARANTINE ===",flush=True)
        monthly=meta.groupBy("month").agg(F.sum("expected_records").alias("input"))
        vm=v.join(meta,"batch_id").groupBy("month").count().withColumnRenamed("count","valid")
        qm=q.join(meta,"batch_id").groupBy("month").count().withColumnRenamed("count","quarantined")
        monthly.join(vm,"month","left").join(qm,"month","left").fillna(0).orderBy("month").show(10,False)
        spark.table("silver.source_progress").where("source_id='cosmetics'").show(5,False)
        print("COSMETICS_AUDIT_PASS "+json.dumps({"scope":mode,"input":n,"valid":valid,"quarantined":rejected,
            "raw_five_months":raw_total,"reserved_replay_records":staged_replay,
            "not_processed":None if raw_total is None else raw_total-n}),flush=True)
    finally:spark.stop()

if __name__=="__main__":main()
