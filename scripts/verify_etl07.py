"""Reuse the existing ETL06 isolated fixture Lakehouse, without rerunning ingestion."""
import json
from pathlib import Path
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.silver_clean import preview, emit, classify, split
from common.bronze import require, EVENT_FIELDS, ddl

def edge_cases(spark):
    """Tiny synthetic edge cases, never written into Bronze."""
    from datetime import datetime
    from decimal import Decimal
    from pyspark.sql import functions as F
    base = dict(event_id="edge",source_id="multi_category",source_file_id="a"*64,source_row_number=1,
        event_time="2019-10-03 08:00:00 UTC",event_type=" VIEW ",product_id="101",
        category_id="900000000000000001",category_code=" Electronics.Phone ",brand=" DEMO ",
        price="0",user_id="0001",user_session=" S1 ",batch_id="edge",ingestion_mode="historical",
        ingested_at=datetime(2019,10,3),source_error=None,raw_payload=None)
    cases = [
        ("normal",{}), ("same_content_distinct_id",{}),
        ("negative_rounds_zero",{"price":"-0.00001"}),
        ("price_overflow",{"price":"999999999999999999999.00"}),
        ("bad_category",{"category_id":"bad"}),
        ("bad_date",{"event_time":"2019-02-30 00:00:00 UTC"}),
        ("id_overflow",{"user_id":"9223372036854775808"}),
        ("decimal_id",{"product_id":"101.5"}),
        ("null_type",{"event_type":None}),
        ("missing",{"brand":None,"category_code":" ","user_session":" "}),
        ("other_source",{"source_id":"cosmetics"}),
    ]
    raw=spark.createDataFrame([tuple(dict(base,**changes,event_id=name)[k] for k,_ in EVENT_FIELDS)
                               for name,changes in cases],ddl(EVENT_FIELDS))
    old=spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled","true")
        good,bad=split(classify(raw))
        g={x.event_id:x for x in good.collect()}
        b={x.event_id:x.reason for x in bad.collect()}
        require(len(g)==7 and len(b)==4,"Edge case split mismatch")
        x=g["normal"]
        require(x.event_type=="view" and x.brand=="demo" and x.category_code=="electronics.phone" and
                x.category_id==900000000000000001 and x.user_key=="multi_category:1" and
                x.user_session=="S1" and x.price==Decimal("0.0000") and x.price_valid,"Normalization mismatch")
        require(g["other_source"].user_key=="cosmetics:1","Source collision")
        require(g["negative_rounds_zero"].price is None and not g["negative_rounds_zero"].price_valid,
                "Negative price rounded into valid zero")
        require(g["price_overflow"].price is None and g["bad_category"].category_id is None,
                "Overflow or invalid category not handled")
        require(g["missing"].session_missing and g["missing"].brand=="unknown" and
                g["missing"].category_code=="unknown","Missing field handling")
        require("INVALID_EVENT_TIME" in b["bad_date"] and "INVALID_USER_ID" in b["id_overflow"] and
                "INVALID_PRODUCT_ID" in b["decimal_id"] and "INVALID_EVENT_TYPE" in b["null_type"],
                "Required field validation")
    finally:
        spark.conf.set("spark.sql.ansi.enabled",old)
    print("ETL07_EDGE_CASES_PASS (11 synthetic records, ANSI=true)",flush=True)
    return "PASS"


def main():
    a=cli_args(__doc__)
    c=load_config(a.config)
    require(c["mode"]=="local","Fixture is local-only")
    root=Path(__file__).resolve().parents[1]
    run=root/"runtime"/("etl06_"+a.batch_id)
    lake=run/"lakehouse"
    db=run/"metastore_db"
    require(lake.is_dir() and db.is_dir(),"ETL06 isolated Lakehouse/metastore missing")
    evidence=json.loads((run/"results.json").read_text(encoding="utf-8"))
    require(evidence["task"]=="ETL06" and evidence["status"]=="PASS" and evidence["lakehouse"]==lake.resolve().as_uri(),
            "ETL06 evidence does not match the existing local Lakehouse")
    bids=[x["batch_id"] for f in evidence["fixtures"] for x in f["first"]]
    require(len(bids)==7,"Expected 7 ETL06 fixture batches")
    c["storage"]["root"]=lake.resolve().as_uri()
    c["catalog"]["local_db"]=str(db.resolve())
    spark=get_spark(c,"clickflow-etl07-fixture")
    try:
        spark.sparkContext.setLogLevel("WARN")
        report=preview(spark,c,bids,"REUSED_ETL06_LOCAL_FIXTURE",fixture=True)
        report["spark_edge_cases"]=edge_cases(spark)
        emit(report,root/"results/etl07/fixture_preview.json")
        print("ETL07_FIXTURE_PASS",flush=True)
    finally:
        spark.stop()
if __name__=="__main__":
    main()
