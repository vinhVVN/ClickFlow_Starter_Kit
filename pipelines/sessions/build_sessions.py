"""ANA05–06. Local full-history refresh from append-only Silver, one writer."""
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from pipelines.sessions.reconstruct_sessions import prepare, validate, session_frame, require_empty
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

C = F.col
SESSIONS = "silver.fact_sessions"
PRODUCTS = "silver.dim_products"
PAIRS = "silver.fact_session_products"


def dimension(events, batch):
    # Field-wise last known observation. ETL uses "unknown" for missing text.
    def latest(name):
        value = C(name)
        if name != "category_id":
            value = F.lower(F.trim(value))
            value = F.when(~value.isin("", "unknown"), value)
        item = F.struct("event_time", "event_id", value.alias("v"))
        result = F.max(F.when(value.isNotNull(), item))
        field = result.getField("v")
        if name != "category_id":
            field = F.coalesce(field, F.lit("unknown"))
        return field.alias(name), result.getField("event_time")

    fields, times = zip(*(latest(k) for k in ("category_id", "category_code", "brand")))
    return events.groupBy("product_key", "source_id", "product_id").agg(
        *fields, F.greatest(*times).alias("metadata_event_time"),
        F.lit(batch).alias("updated_batch_id"))


def session_products(events, sessions, batch):
    keys = ["session_key", "product_key"]
    window = Window.partitionBy(*keys)
    t = C("event_time")
    action = C("event_type")
    # Each minimum is constant within its pair. Strict comparisons exclude ties.
    staged = (events.where(C("session_key").isNotNull())
              .withColumn("v", F.min(F.when(action == "view", t)).over(window))
              .withColumn("c", F.min(F.when(action == "cart", t)).over(window))
              .withColumn("vc", F.min(F.when((action == "cart") & (t > C("v")), t)).over(window)))
    counts = [F.count_if(action == k).alias(k.split("_")[0] + "_count")
              for k in ("view", "cart", "remove_from_cart", "purchase")]
    pairs = staged.groupBy(*keys).agg(
        F.min("v").alias("first_view_time"), F.min("c").alias("first_cart_time"),
        F.min("vc").alias("first_cart_after_view_time"),
        F.min(F.when((action == "purchase") & (t > C("vc")), t)).alias("first_purchase_after_cart_time"),
        F.min(F.when((action == "purchase") & (t > C("c")), t)).alias("first_purchase_after_any_cart_time"),
        *counts)
    cohort = sessions.select("session_key", "source_id", "session_date", "is_finalized")
    return pairs.join(cohort, "session_key").select(
        *keys, "source_id", "session_date", *pairs.columns[2:],
        C("first_cart_after_view_time").isNotNull().alias("has_ordered_view_cart"),
        C("first_purchase_after_cart_time").isNotNull().alias("has_ordered_funnel"),
        "is_finalized", F.lit(batch).alias("updated_batch_id"))


def guard(spark, batch):
    if not spark.sparkContext.master.startswith("local[") or spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("ANA05–08 requires local Spark and UTC")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", batch):
        raise ValueError("Invalid batch ID")


def check_frame(spark, name, df, keys):
    if df.dtypes != spark.table(name).dtypes:
        raise ValueError(f"Contract mismatch {name}: {df.dtypes}")
    require_empty(df.groupBy(*keys).count().where("count > 1 OR " + " OR ".join(
        k + " IS NULL" for k in keys)), "Missing or duplicate key in " + name)


def build_sessions(spark, batch):
    guard(spark, batch)
    events = prepare(spark.table("silver.fact_events")).persist()
    progress = spark.table("silver.source_progress")
    cached = [events]
    try:
        if events.where(C("batch_id") == batch).select("source_id").distinct().count() != 1:
            raise ValueError("Expected one ready Silver source for batch")
        validate(events, progress)
        valid = events.where(~C("missing"))
        sessions = session_frame(valid, progress, batch).persist()
        cached.append(sessions)
        dim = dimension(events, batch).persist()
        cached.append(dim)
        pairs = session_products(valid, sessions, batch).persist()
        cached.append(pairs)
        tables = [(SESSIONS, sessions, ["session_key"]), (PRODUCTS, dim, ["product_key"]),
                  (PAIRS, pairs, ["session_key", "product_key"])]
        for name, df, keys in tables:
            check_frame(spark, name, df, keys)
        metrics = ["view_count", "cart_count", "remove_count", "purchase_count"]
        totals = pairs.groupBy("session_key").agg(F.count("*").alias("unique_products"),
                                                  *(F.sum(k).alias(k) for k in metrics))
        require_empty(sessions.select(*totals.columns).exceptAll(totals), "Session/product totals mismatch")
        total, eligible = events.agg(F.count("*"), F.count("session_key")).first()
        if (sessions.agg(F.sum("event_count")).first()[0] or 0) != eligible:
            raise ValueError("Event count mismatch")
        for name, df, keys in tables:
            match = " AND ".join(f"t.{k}=s.{k}" for k in keys)
            (DeltaTable.forName(spark, name).alias("t").merge(df.alias("s"), match)
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        return dict(events=total, missing_session=total-eligible, sessions=sessions.count(),
                    products=dim.count(), pairs=pairs.count(), batch=batch)
    finally:
        for frame in reversed(cached):
            frame.unpersist()


def main():
    args = cli_args(__doc__)
    cfg = load_config(args.config)
    if cfg["mode"] != "local" or cfg["analytics"]["session_timeout_minutes"] != 30 or cfg["analytics"]["strict_order"] is not True:
        raise ValueError("Expected local contract v1.0")
    spark = get_spark(cfg, "clickflow-ana05-06")
    try:
        print(build_sessions(spark, args.batch_id))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
