"""ANA05–06. Local or YARN full-history refresh from append-only Silver, one writer."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from pipelines.sessions.reconstruct_sessions import prepare, validate, session_frame, require_empty
from pyspark.sql import functions as F, Window
from pyspark import StorageLevel
from time import monotonic
from pipelines.sessions.analytics_runtime import guard, validate_config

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


def check_frame(spark, name, df, keys):
    if df.dtypes != spark.table(name).dtypes:
        raise ValueError(f"Contract mismatch {name}: {df.dtypes}")
    require_empty(df.groupBy(*keys).count().where("count > 1 OR " + " OR ".join(
        k + " IS NULL" for k in keys)), "Missing or duplicate key in " + name)


def check_ready_batches(events, progress, manifest):
    # Full refresh consumes all event batches, not just the trigger.
    ready = manifest.where(
        C("status").isin("SILVER_READY", "PUBLISHED"))
    keys = ["source_id", "batch_id"]
    require_empty(events.select(*keys).distinct().join(ready, keys, "left_anti"),
                  "Unready Silver batch in full history")
    require_empty(events.select("source_id").distinct().join(progress, "source_id", "left_anti"),
                  "Missing source progress")


def affected_sessions(spark, valid, sessions, batch):
    """Include coverage changes and recover missing pairs after interrupted writes."""
    old = spark.table(SESSIONS)
    keys = ["session_key", "product_key"]
    current = valid.select(*keys).distinct()
    previous = spark.table(PAIRS).select(*keys)
    require_empty(old.alias("o").join(sessions.alias("n"), "session_key", "left")
                  .where("n.event_count IS NULL OR n.event_count < o.event_count"),
                  "Silver session history shrank")
    require_empty(previous.join(current, keys, "left_anti"), "Silver pair history shrank")
    changed = sessions.drop("updated_batch_id").exceptAll(old.drop("updated_batch_id"))
    touched = valid.where(C("batch_id") == batch)
    missing = current.join(previous, keys, "left_anti")
    return (changed.select("session_key").union(touched.select("session_key"))
            .union(missing.select("session_key")).distinct())


def merge_frames(spark, tables, *, incremental, fast=False):
    # Commit sessions last so retry can detect coverage-only changes.
    for name, df, keys in reversed(tables):
        started = monotonic()
        if fast:
            print("ANA12_FAST_MERGE_START " + name, flush=True)
        condition = ""
        if incremental:
            same = " AND ".join(f"t.{c} <=> s.{c}" for c in df.columns
                                if c != "updated_batch_id")
            condition = f" AND NOT ({same})"
        match = " AND ".join(f"t.{k}=s.{k}" for k in keys)
        df.createOrReplaceTempView("tv3_silver_updates")
        try:
            spark.sql(f"""MERGE INTO {name} t USING tv3_silver_updates s ON {match}
                          WHEN MATCHED{condition} THEN UPDATE SET *
                          WHEN NOT MATCHED THEN INSERT *""").collect()
        finally:
            spark.catalog.dropTempView("tv3_silver_updates")
        if fast:
            print(f"ANA12_FAST_MERGE_DONE {name} seconds={monotonic()-started:.1f}", flush=True)


def coverage_changed_keys(old, progress):
    """Recompute eligibility from persisted boundaries, not all historical events."""
    bounds = progress.select("source_id", "coverage_start", "complete_through")
    margin = F.expr("INTERVAL 30 MINUTES")
    current = F.coalesce(
        (C("session_start") >= C("coverage_start") + margin)
        & (C("session_end") + margin <= C("complete_through")), F.lit(False))
    return (old.join(F.broadcast(bounds), "source_id", "left")
            .where(~C("is_finalized").eqNullSafe(current)
                   | ~C("is_censored").eqNullSafe(~current))
            .select("session_key"))


def fast_session_keys(route_events, old, progress):
    return (route_events.where(~C("missing")).select("session_key")
            .union(coverage_changed_keys(old, progress)).distinct())


def build_sessions_fast(spark, batch, route_batches):
    """Opt-in route-scoped refresh under ETL12B's verified preceding snapshot.

    All route batches plus coverage-only changes are recomputed from full histories
    of affected keys. Sessions commit last: interrupted pair/product writes are
    replayable. Full Gold snapshot and final audit remain the caller's responsibility.
    """
    import re
    ids = tuple(route_batches)
    if (not ids or batch not in ids or len(ids) != len(set(ids))
            or not all(isinstance(x, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,120}", x) for x in ids)):
        raise ValueError("Invalid fast ANA12 route batches")

    started = monotonic()
    cached = []
    def cache(frame):
        frame = frame.persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(frame)
        return frame

    # Avoid hashing unrelated columns and caching the entire wide event history.
    fields = ("source_id", "event_type", "event_id", "batch_id", "event_date",
              "event_time", "session_missing", "user_key", "user_id", "product_key",
              "product_id", "user_session", "category_id", "category_code", "brand")
    events = prepare(spark.table("silver.fact_events").select(*fields))
    progress = spark.table("silver.source_progress")
    old = spark.table(SESSIONS)
    try:
        route = cache(events.where(C("batch_id").isin(*ids)))
        if route.where(C("batch_id") == batch).select("source_id").distinct().count() != 1:
            raise ValueError("Expected one ready Silver source for anchor")
        if spark.sparkContext.master == "yarn":
            check_ready_batches(events, progress, spark.table("bronze.ingestion_manifest"))
        validate(route, progress)
        # Detect cross-batch duplication against all history without shuffling
        # every unrelated event ID; the preceding audited snapshot is trusted.
        new_ids = route.select("event_id").distinct()
        require_empty(events.select("event_id").join(new_ids, "event_id", "left_semi")
                      .groupBy("event_id").count().where("count > 1"),
                      "Route event ID duplicated in history")
        # Historical invariant is provided by the prior audited publish plus the
        # caller's verified route. A full count/eligible reconciliation is retained.
        total, eligible = events.agg(F.count("*"), F.count("session_key")).first()
        affected = cache(fast_session_keys(route, old, progress))
        product_keys = cache(route.select("product_key").distinct())
        valid = cache(events.where(~C("missing")).join(affected, "session_key", "left_semi"))
        sessions = cache(session_frame(valid, progress, batch))
        dim = cache(dimension(events.join(product_keys, "product_key", "left_semi"), batch))
        pairs = cache(session_products(valid, sessions, batch))
        # Scoped history/recovery checks; prior publish must be a valid baseline.
        previous = old.join(affected, "session_key", "left_semi")
        require_empty(previous.alias("o").join(sessions.alias("n"), "session_key", "left")
                      .where("n.event_count IS NULL OR n.event_count < o.event_count"),
                      "Affected session history shrank")
        pair_keys = ["session_key", "product_key"]
        previous_pairs = spark.table(PAIRS).join(affected, "session_key", "left_semi")
        require_empty(previous_pairs.select(*pair_keys).join(pairs.select(*pair_keys), pair_keys, "left_anti"),
                      "Affected pair history shrank")
        require_empty(spark.table(PRODUCTS).join(product_keys, "product_key", "left_semi")
                      .join(dim, "product_key", "left_anti"), "Affected product history shrank")

        tables = [(SESSIONS, sessions, ["session_key"]), (PRODUCTS, dim, ["product_key"]),
                  (PAIRS, pairs, pair_keys)]
        for name, df, keys in tables:
            check_frame(spark, name, df, keys)
        metrics = ["view_count", "cart_count", "remove_count", "purchase_count"]
        totals = pairs.groupBy("session_key").agg(F.count("*").alias("unique_products"),
                                                  *(F.sum(k).alias(k) for k in metrics))
        require_empty(sessions.select(*totals.columns).exceptAll(totals), "Session/product totals mismatch")
        if (sessions.agg(F.sum("event_count")).first()[0] or 0) != valid.count():
            raise ValueError("Affected session event count mismatch")
        report = dict(events=total, missing_session=total-eligible, sessions=sessions.count(),
                      products=dim.count(), pairs=pairs.count(), batch=batch,
                      scope="affected", route_batches=len(ids))
        print(f"ANA12_FAST_SCOPED {report} seconds={monotonic()-started:.1f}", flush=True)
        merge_frames(spark, tables, incremental=True, fast=True)
        # Retain whole-history count reconciliation before Gold can be published.
        persisted = spark.table(SESSIONS).agg(F.sum("event_count")).first()[0] or 0
        if persisted != eligible:
            raise ValueError("Fast ANA12 full session coverage/count mismatch")
        print(f"ANA12_FAST_SESSION_PASS seconds={monotonic()-started:.1f}", flush=True)
        return report
    finally:
        for frame in reversed(cached):
            frame.unpersist()


def build_sessions(spark, batch, *, config=None, incremental=False,
                   route_batches=None, checked_tables=None):
    tables = ("silver.fact_events", "silver.source_progress", SESSIONS, PRODUCTS, PAIRS)
    if spark.sparkContext.master == "yarn":
        tables += ("bronze.ingestion_manifest",)
    guard(spark, batch, config, tables, checked_tables=checked_tables)
    if route_batches is not None:
        if not incremental:
            raise ValueError("Fast ANA12 requires incremental mode")
        return build_sessions_fast(spark, batch, route_batches)
    events = prepare(spark.table("silver.fact_events")).persist()
    progress = spark.table("silver.source_progress")
    cached = [events]
    try:
        if events.where(C("batch_id") == batch).select("source_id").distinct().count() != 1:
            raise ValueError("Expected one ready Silver source for batch")
        if spark.sparkContext.master == "yarn":
            check_ready_batches(events, progress, spark.table("bronze.ingestion_manifest"))
        validate(events, progress)
        valid = events.where(~C("missing"))
        sessions = session_frame(valid, progress, batch).persist()
        cached.append(sessions)
        dim = dimension(events, batch).persist()
        cached.append(dim)
        total, eligible = events.agg(F.count("*"), F.count("session_key")).first()
        if (sessions.agg(F.sum("event_count")).first()[0] or 0) != eligible:
            raise ValueError("Event count mismatch")
        if incremental:
            keys = affected_sessions(spark, valid, sessions, batch).persist()
            cached.append(keys)
            valid = valid.join(keys, "session_key", "left_semi")
            sessions = sessions.join(keys, "session_key", "left_semi").persist()
            cached.append(sessions)
            require_empty(spark.table(PRODUCTS).join(dim, "product_key", "left_anti"),
                          "Silver product history shrank")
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
        report = dict(events=total, missing_session=total-eligible, sessions=sessions.count(),
                      products=dim.count(), pairs=pairs.count(), batch=batch)
        merge_frames(spark, tables, incremental=incremental)
        return report
    finally:
        for frame in reversed(cached):
            frame.unpersist()


def main():
    args = cli_args(__doc__)
    cfg = load_config(args.config)
    validate_config(cfg)
    spark = get_spark(cfg, "clickflow-ana05-06")
    try:
        print(build_sessions(spark, args.batch_id, config=cfg))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
