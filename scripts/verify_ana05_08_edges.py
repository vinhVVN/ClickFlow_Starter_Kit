"""Synthetic edge cases. No persistent tables required."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession, functions as F
from pipelines.sessions.build_sessions import prepare, validate, session_frame, dimension, session_products
from pipelines.gold.build_gold_analytics import finalized_pairs, funnel, abandonment


def check(condition, msg):
    if not condition:
        raise AssertionError(msg)
    print("PASS", msg, flush=True)


def verify(s):
    actions = dict(v="view", c="cart", p="purchase", r="remove_from_cart")
    specs = [
        ("tied", "vcp", [0,0,1]), ("equal_purchase","vcp",[0,1,1]),
        ("early","cpvc",[0,1,2,3]), ("no_view","cp",[0,1]),
        ("multiple","vvcpcp",[0,1,2,3,4,5]), ("only","p",[0]),
        ("open","vc",[3599,3601]), ("left","vc",[-1,0]), ("removed","vcr",[0,1,2]),
        ("reverse","pc",[0,1]), ("blank","v",[0])]
    records = []
    for i,(name,types,seconds) in enumerate(specs,1):
        for j,(action,sec) in enumerate(zip(types,seconds)):
            brand = "unknown" if j else "first"
            if name=="tied":
                brand = ["before","after",None][j]
            records.append((f"{i:02d}-{j}",i," " if name=="blank" else name,actions[action],
                            sec, None if name=="only" else name,brand))
    raw = s.createDataFrame(records,"event_id string, product_id long, user_session string, event_type string, sec int, category_code string, brand string")
    events = prepare(raw.selectExpr("*","'multi_category' source_id","1L user_id","'multi_category:1' user_key",
        "concat('multi_category:',product_id) product_key","trim(user_session)='' session_missing",
        "timestamp'2019-10-03 08:00:00' + sec * interval 1 second event_time",
        "date'2019-10-03' event_date","'edge' batch_id","cast(null as bigint) category_id"))
    progress = s.sql("""SELECT 'multi_category' source_id,timestamp'2019-10-03 07:30:00' coverage_start,
                     timestamp'2019-10-03 09:30:00' complete_through""")
    validate(events, progress)
    valid = events.where("not missing")
    sessions = session_frame(valid, progress,"edge").cache()
    dim = dimension(events,"edge").cache()
    pairs = session_products(valid,sessions,"edge").cache()
    values = {x.product_id:x for x in dim.collect()}
    check(len(values)==11 and sessions.count()==pairs.count()==10, "Blank session excluded, product retained")
    check(values[1].brand=="after" and values[1].metadata_event_time.second==1 and
          values[5].brand=="first" and values[6].category_code=="unknown",
          "Metadata tie, missing fields, last known brand, unknown category")
    p = {x.product_key:x for x in pairs.collect()}
    check(not p["multi_category:1"].has_ordered_view_cart and
          not p["multi_category:2"].has_ordered_funnel,"Strict ties at both funnel steps")
    first = p["multi_category:5"]
    check(first.view_count==first.cart_count==first.purchase_count==2 and
          first.first_cart_after_view_time.second==2 and first.first_purchase_after_cart_time.second==3,
          "Repeated events counted once per pair, earliest valid steps")
    base = finalized_pairs(pairs,dim).cache()
    rows = {x.category_code:x for x in funnel(base,"edge",True).collect()}
    carts = {x.category_code:x for x in abandonment(base,"edge").collect()}
    check(len(rows)==len(carts)==8 and not {"open","left"} & (rows.keys()|carts.keys()),
          "Both coverage boundaries exclude censored pairs from both Gold metrics")
    check(rows["unknown"].conversion_rate is None and rows["unknown"].view_to_cart_rate is None and
          rows["unknown"].cart_to_purchase_rate is None and carts["unknown"].abandonment_rate is None,
          "Four rates NULL on zero denominators")
    check(rows["early"].cart_after_view_pairs==1 and rows["early"].purchased_after_cart_pairs==0 and
          carts["early"].purchased_after_any_cart_pairs==1 and carts["no_view"].cart_pairs==1 and
          carts["no_view"].abandoned_pairs==0,"Any cart differs from ordered cart, cart without view")
    check(carts["equal_purchase"].abandoned_pairs==carts["reverse"].abandoned_pairs==
          carts["removed"].remove_pairs==carts["removed"].abandoned_pairs==1,
          "Equal or earlier purchase cannot convert cart, remove separate")
    check(rows["multiple"].purchased_after_cart_pairs==carts["multiple"].cart_pairs==1 and
          sum(x.viewed_pairs for x in rows.values())==funnel(base,"edge").first().viewed_pairs,
          "Daily/category reconciliation")
    moved = progress.withColumn("complete_through",F.expr("complete_through + interval 1 second"))
    check(session_frame(valid,moved,"edge").where("is_finalized").count()==9,
          "Coverage-only advance finalizes exactly one session at 30 minutes")


if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[2]").appName("ana05-08-edges")
             .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions",2)
             .config("spark.sql.catalogImplementation","in-memory").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        verify(spark)
    finally:
        spark.stop()
