"""ANA07–08. Stage three snapshots only. Publication belongs to TV2."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pyspark.sql import functions as F
from pipelines.sessions.build_sessions import PAIRS, PRODUCTS, SESSIONS, check_frame, require_empty
from pipelines.sessions.analytics_runtime import guard

C = F.col
DAILY = "gold.funnel_daily"
CATEGORY = "gold.funnel_by_category"
CART = "gold.cart_abandonment"
DAY = ["source_id", "session_date"]


def ratio(n, d):
    return F.when(C(d) > 0, C(n) / C(d))


def finalized_pairs(pairs, products):
    dim = products.select("source_id", "product_key", "category_code")
    return (pairs.where("is_finalized").join(dim, ["source_id", "product_key"], "left")
            .withColumn("category_code", F.coalesce("category_code", F.lit("unknown"))))


def funnel(frame, batch, category=False):
    group = DAY + (["category_code"] if category else [])
    n1, n2, n3 = "viewed_pairs", "cart_after_view_pairs", "purchased_after_cart_pairs"
    return frame.groupBy(*group).agg(
        F.count_if(C("first_view_time").isNotNull()).alias(n1),
        F.count_if("has_ordered_view_cart").alias(n2),
        F.count_if("has_ordered_funnel").alias(n3),
        F.count_if((C("purchase_count") > 0) & ~C("has_ordered_funnel")).alias("direct_purchase_pairs")
    ).select(F.lit(batch).alias("run_id"), *DAY, n1, n2, n3, "direct_purchase_pairs",
             ratio(n2, n1).alias("view_to_cart_rate"), ratio(n3, n2).alias("cart_to_purchase_rate"),
             ratio(n3, n1).alias("conversion_rate"), *group[2:])


def abandonment(frame, batch):
    cart = C("first_cart_time").isNotNull()
    bought = C("first_purchase_after_any_cart_time").isNotNull()
    return frame.groupBy(*DAY, "category_code").agg(
        F.count_if(cart).alias("cart_pairs"),
        F.count_if(cart & bought).alias("purchased_after_any_cart_pairs"),
        F.count_if(cart & ~bought).alias("abandoned_pairs"),
        F.count_if(C("remove_count") > 0).alias("remove_pairs")
    ).select(F.lit(batch).alias("run_id"), "*", ratio("abandoned_pairs", "cart_pairs").alias("abandonment_rate"))


def stage_ana07_08(spark, batch, *, config=None):
    guard(spark, batch, config, (SESSIONS, PRODUCTS, PAIRS, "gold.publish_state",
                                 DAILY, CATEGORY, CART))
    require_empty(spark.table("gold.publish_state").where(
        (C("stream_name") == "business") & (C("run_id") == batch)), "Published run is immutable")
    for name in (SESSIONS, PRODUCTS, PAIRS):
        require_empty(spark.table(name).where(~C("updated_batch_id").eqNullSafe(F.lit(batch))),
                      "Incomplete Silver refresh: " + name)
    if not spark.table(PRODUCTS).limit(1).count():
        raise ValueError("Run ANA05–06 first")
    base = finalized_pairs(spark.table(PAIRS), spark.table(PRODUCTS)).persist()
    try:
        outputs = {DAILY: funnel(base, batch), CATEGORY: funnel(base, batch, True),
                   CART: abandonment(base, batch)}
        for name, frame in outputs.items():
            keys = ["run_id", *DAY] + ([] if name == DAILY else ["category_code"])
            check_frame(spark, name, frame, keys)
            if name != CART:
                require_empty(frame.where("viewed_pairs < cart_after_view_pairs OR "
                                          "cart_after_view_pairs < purchased_after_cart_pairs"), "Funnel inversion")
        for name, frame in outputs.items():
            location = spark.sql(f"DESCRIBE DETAIL {name}").first().location
            (frame.write.format("delta").mode("overwrite")
             .option("replaceWhere", f"run_id = '{batch}'").save(location))
        return dict(run_id=batch, finalized_pairs=base.count(), staged=list(outputs), published=False)
    finally:
        base.unpersist()


if __name__ == "__main__":
    raise NotImplementedError("Full business snapshot needs ANA09–12. Use stage_ana07_08.py for staging only.")
