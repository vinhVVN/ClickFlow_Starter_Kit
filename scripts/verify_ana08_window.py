"""ANA02 six-hour sensitivity, independent of Gold. Small synthetic and ETL04 fixtures."""
import json
import sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from pyspark.sql import SparkSession, functions as F
from pipelines.gold.ana08_window import window_status
from pipelines.sessions.reconstruct_sessions import prepare


def test(s):
    bounds = s.sql("""SELECT source_id,timestamp'2019-10-03 00:00:00' coverage_start,
                    timestamp'2019-10-04 00:00:00' complete_through
                    FROM VALUES ('multi_category'),('cosmetics') t(source_id)""")
    raw = json.loads((ROOT/"results/etl04/etl04_fixture_sample.json").read_text())["rows"]
    rows = [(x["source_id"],x["user_id"],x["user_session"],x["product_key"],x["event_time"],x["event_type"]) for x in raw]
    fields = ["source_id","user_id","user_session","product_key","time","event_type"]
    for late in (0,1):
        events = s.createDataFrame(rows,fields).withColumn("event_time",F.to_timestamp("time"))
        result = {r.status:r["count"] for r in window_status(prepare(events),bounds).groupBy("status").count().collect()}
        if result!={"converted":1+late,"abandoned":2-late}:
            raise AssertionError(result)
        print("PASS BR11 6h", "late" if late else "initial", result, flush=True)
        rows.append(("multi_category","2","s2","multi_category:101","2019-10-03 08:06:00","purchase"))
    cases = s.sql("""SELECT 'multi_category' source_id, k session_key, 'multi_category:101' product_key,
      timestamp'2019-10-03 12:00:00' + offset_s * interval 1 second event_time, action event_type
      FROM VALUES ('exact',0,'cart'),('exact',21600,'purchase'),('past',0,'cart'),('past',21601,'purchase'),
      ('tie',0,'cart'),('tie',0,'purchase'),('tie_ok',0,'cart'),('tie_ok',0,'purchase'),('tie_ok',1,'purchase'),
      ('end',21600,'cart'),('prior',-1,'purchase'),('prior',0,'cart') t(k,offset_s,action)""")
    result = {r.session_key:r.status for r in window_status(cases,bounds).collect()}
    if result!=dict(exact="converted",past="abandoned",tie="ambiguous",tie_ok="converted",
                    end="insufficient",prior="abandoned"):
        raise AssertionError(result)
    print("PASS BR11 boundaries",result)


if __name__=="__main__":
    spark = (SparkSession.builder.master("local[2]").appName("ana08-window")
             .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions",2)
             .config("spark.sql.catalogImplementation","in-memory").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        test(spark)
    finally:
        spark.stop()
