"""ANA07–11. Stage six business snapshots under a shared run_id. Publication belongs to TV2."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pyspark.sql import Window, functions as F
from pipelines.sessions.build_sessions import PAIRS, PRODUCTS, SESSIONS, check_frame, require_empty
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from pipelines.sessions.analytics_runtime import guard, validate_config
from pipelines.sessions.reconstruct_sessions import prepare, ordered_events
from pipelines.gold.customer_journey import JOURNEY, customer_journey, reconcile_journey
from pipelines.gold.hourly_behavior import HOURLY, hourly_behavior

C = F.col
DAILY = "gold.funnel_daily"
CATEGORY = "gold.funnel_by_category"
CART = "gold.cart_abandonment"
PERFORMANCE = "gold.product_performance"
DAY = ["source_id", "session_date"]


def ratio(n, d):
    return F.when(C(d) > 0, C(n) / C(d))


def finalized_pairs(pairs, products):
    dim = products.select("source_id", "product_key", "category_code", "brand")
    return (pairs.where("is_finalized").join(dim, ["source_id", "product_key"], "left")
            .withColumn("category_code", F.coalesce("category_code", F.lit("unknown")))
            .withColumn("brand", F.coalesce("brand", F.lit("unknown"))))


def _funnel_counts(frame, batch, dimensions):
    group = DAY + dimensions
    n1, n2, n3 = "viewed_pairs", "cart_after_view_pairs", "purchased_after_cart_pairs"
    return frame.groupBy(*group).agg(
        F.count_if(C("first_view_time").isNotNull()).alias(n1),
        F.count_if("has_ordered_view_cart").alias(n2),
        F.count_if("has_ordered_funnel").alias(n3),
        F.count_if((C("purchase_count") > 0) & ~C("has_ordered_funnel")).alias("direct_purchase_pairs")
    ).select(F.lit(batch).alias("run_id"), *DAY, n1, n2, n3, "direct_purchase_pairs",
             ratio(n2, n1).alias("view_to_cart_rate"), ratio(n3, n2).alias("cart_to_purchase_rate"),
             ratio(n3, n1).alias("conversion_rate"), *group[2:])


def funnel(frame, batch, category=False):
    return _funnel_counts(frame, batch, ["category_code"] if category else [])


def product_performance(frame, batch, minimum_viewed_pairs):
    """ANA09. Use the same finalized pair snapshot as ANA07, including direct purchases."""
    if type(minimum_viewed_pairs) is not int or minimum_viewed_pairs < 1:
        raise ValueError("minimum_viewed_pairs must be a positive integer")
    products = _funnel_counts(frame, batch, ["product_key", "category_code", "brand"])
    cohort = Window.partitionBy("run_id", *DAY, "category_code")
    views = F.sum("viewed_pairs").over(cohort)
    purchases = F.sum("purchased_after_cart_pairs").over(cohort)
    return (products.withColumn("category_conversion_rate", F.when(views > 0, purchases / views))
            .withColumn("conversion_gap", C("conversion_rate") - C("category_conversion_rate"))
            .withColumn("is_low_conversion", (C("viewed_pairs") >= minimum_viewed_pairs)
                        & (C("conversion_gap") < 0)))


def product_dropoffs(products):
    """Counts and conditional loss rates for reporting, outside the fixed 16-column table."""
    return products.select(
        "*", (C("viewed_pairs") - C("cart_after_view_pairs")).alias("lost_before_cart"),
        (C("cart_after_view_pairs") - C("purchased_after_cart_pairs")).alias("lost_after_cart"),
        (1 - C("view_to_cart_rate")).alias("view_to_cart_dropoff"),
        (1 - C("cart_to_purchase_rate")).alias("cart_to_purchase_dropoff"))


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
    """Preserve the original three-table entry point for existing callers."""
    return _stage(spark, batch, config, full=False)


def stage_business(spark, batch, *, config):
    validate_config(config)
    return _stage(spark, batch, config, full=True)


def run_ana12(spark, batch, *, config, route_batches=None, checked_tables=None):
    """Single-writer Silver refresh and business staging. TV2 owns publication."""
    validate_config(config)
    return _stage(spark, batch, config, full=True, incremental=True,
                  route_batches=route_batches, checked_tables=checked_tables)


def _stage(spark, batch, config, *, full, incremental=False,
           route_batches=None, checked_tables=None):
    tables = (SESSIONS, PRODUCTS, PAIRS, "gold.publish_state", DAILY, CATEGORY, CART)
    if full:
        tables += ("silver.fact_events", PERFORMANCE, JOURNEY, HOURLY)
    guard(spark, batch, config, tables, checked_tables=checked_tables)
    require_empty(spark.table("gold.publish_state").where(
        (C("stream_name") == "business") & (C("run_id") == batch)), "Published run is immutable")
    if incremental:
        from pipelines.sessions.build_sessions import build_sessions
        silver = build_sessions(spark, batch, config=config, incremental=True,
                                route_batches=route_batches, checked_tables=checked_tables)
        print("ANA12 Silver candidates", silver, flush=True)
    else:
        for name in (SESSIONS, PRODUCTS, PAIRS):
            require_empty(spark.table(name).where(~C("updated_batch_id").eqNullSafe(F.lit(batch))),
                          "Incomplete Silver refresh: " + name)
    if not spark.table(PRODUCTS).limit(1).count():
        raise ValueError("Run ANA05–06 first")
    base = finalized_pairs(spark.table(PAIRS), spark.table(PRODUCTS)).persist()
    cached = [base]
    try:
        outputs = {DAILY: funnel(base, batch), CATEGORY: funnel(base, batch, True),
                   CART: abandonment(base, batch)}
        keys = {DAILY: DAY, CATEGORY: [*DAY, "category_code"], CART: [*DAY, "category_code"]}
        if full:
            events = (prepare(spark.table("silver.fact_events"))
                      .select("source_id", "session_key", "missing", "event_time", "event_type",
                              "event_id", "batch_id").persist())
            cached.append(events)
            if not events.where(C("batch_id") == batch).limit(1).count():
                raise ValueError("Missing trigger batch in silver.fact_events")
            ordered = (ordered_events(events)
                       .select("source_id", "session_key", "event_time", "event_type",
                               "previous_type", "gap_seconds", "transition_valid").persist())
            cached.append(ordered)
            reconcile_journey(ordered, spark.table(SESSIONS))
            outputs[PERFORMANCE] = product_performance(
                base, batch, config["analytics"]["minimum_viewed_pairs"])
            outputs[JOURNEY] = customer_journey(ordered, batch)
            outputs[HOURLY] = hourly_behavior(events, batch)
            keys[PERFORMANCE] = [*DAY, "product_key"]
            keys[JOURNEY] = ["source_id", "from_event", "to_event"]
            keys[HOURLY] = ["source_id", "event_date", "hour_of_day", "event_type"]
        for name, frame in outputs.items():
            if route_batches is not None:
                # Only for ETL12B fast business: unpublished staging is audited
                # by audit_gold after write; keep schema guard before any write.
                if frame.dtypes != spark.table(name).dtypes:
                    raise ValueError(f"Contract mismatch {name}: {frame.dtypes}")
                continue
            check_frame(spark, name, frame, ["run_id", *keys[name]])
            if name in (DAILY, CATEGORY, PERFORMANCE):
                require_empty(frame.where("viewed_pairs < cart_after_view_pairs OR "
                                          "cart_after_view_pairs < purchased_after_cart_pairs"), "Funnel inversion")
        for name, frame in outputs.items():
            from time import monotonic
            started = monotonic()
            if route_batches is not None:
                print("ANA12_FAST_GOLD_START " + name, flush=True)
            location = spark.sql(f"DESCRIBE DETAIL {name}").first().location
            (frame.write.format("delta").mode("overwrite")
             .option("replaceWhere", f"run_id = '{batch}'").save(location))
            if route_batches is not None:
                print(f"ANA12_FAST_GOLD_DONE {name} seconds={monotonic()-started:.1f}", flush=True)
        return dict(run_id=batch, finalized_pairs=base.count(), staged=list(outputs), published=False)
    finally:
        for frame in reversed(cached):
            frame.unpersist()


def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    validate_config(config)
    spark = get_spark(config, "clickflow-ana07-11")
    try:
        print(stage_business(spark, args.batch_id, config=config), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
