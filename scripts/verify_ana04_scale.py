"""ANA04 optional local Spark scale check. Synthetic, never counted as real source data."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession, functions as F
from pipelines.sessions.reconstruct_sessions import prepare, ordered_events, session_frame, validate


def main(s):
    if not s.sparkContext.master.startswith("local["):
        raise ValueError("Synthetic local test only")
    # Each 5-event session spans two batches and crosses midnight.
    n = 250000
    test = s.range(n, numPartitions=8).selectExpr("id","id div 5 AS u","id % 5 AS i")
    data = test.selectExpr(
        "sha2(cast(id as string),256) event_id", "'multi_category' source_id",
        "timestamp'2019-10-03 23:58:00' + i * interval 1 minute event_time",
        "element_at(array('view','view','cart','remove_from_cart','purchase'),int(i)+1) event_type",
        "cast(i % 2 as bigint) product_id", "900000000000000001L category_id",
        "'electronics.phone' category_code","'demo' brand","cast(100 as decimal(18,4)) price",
        "u user_id","'s1' user_session","concat('multi_category:',u) user_key",
        "concat('multi_category:',i%2) product_key","false session_missing","true price_valid",
        "if(i<4,'old','new') batch_id","timestamp'2019-10-05 00:00:00' ingested_at"
    ).withColumn("event_date", F.to_date("event_time"))
    bounds = s.sql("""SELECT 'multi_category' source_id, timestamp'2019-10-03 00:00:00' coverage_start,
                         timestamp'2019-10-05 00:00:00' complete_through""")
    size = data.select(F.length(F.encode(F.to_json(F.struct("*")),"UTF-8")).alias("n")).agg(F.sum("n")).first()[0]
    print("Synthetic Silver JSON UTF-8 bytes (no separators between rows)", size,flush=True)
    prepared = prepare(data)
    validate(prepared, bounds)
    ordered = ordered_events(prepared,"new").persist()
    try:
        events = ordered.agg(F.count("*"), F.count_if("transition_valid"), F.max("event_position")).first()
        sessions = session_frame(ordered,bounds,"new")
        valid = """event_count=5 AND duration_seconds=240 AND remove_count=1 AND purchase_count=1
                   AND view_count=2 AND cart_count=1 AND unique_products=2 AND is_finalized
                   AND session_date=date'2019-10-03' AND session_end>=timestamp'2019-10-04 00:00:00'"""
        result = sessions.agg(F.count("*"), F.countDistinct("session_key"), F.count_if(F.expr(valid))).first()
        if size < 100000000 or tuple(events)!=(n,4*n//5,5) or tuple(result)!=(n//5,)*3:
            raise AssertionError((size,events,result))
        print("PASS 250000 events / 50000 cross-day sessions / 200000 transitions / 2 batches")
    finally:
        ordered.unpersist()


if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[2]").appName("ANA04-synthetic")
             .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions",8)
             .config("spark.sql.catalogImplementation","in-memory").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        main(spark)
    finally:
        spark.stop()
