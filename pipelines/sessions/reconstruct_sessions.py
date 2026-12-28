"""ANA04: validate Silver, reconstruct ordered sessions and report coverage (read only)."""
import json
from common.config_loader import cli_args, load_config
from common.identity import SOURCES
from common.spark_session import get_spark
from pyspark.sql import Window, functions as F

C = F.col
EVENTS = ("view", "cart", "remove_from_cart", "purchase")
# Match Python str.strip including tabs and Unicode spaces.
SPACE = r"(?U)^[\s\x1c-\x1f]+|[\s\x1c-\x1f]+$"


def require_empty(df, message):
    if df.limit(1).count():
        raise ValueError(message)


def prepare(events):
    """Keep missing sessions for coverage, but never give them a synthetic key."""
    sid = F.regexp_replace("user_session", SPACE, "")
    missing = sid.isNull() | (sid == "")
    parts = F.array("source_id", C("user_id").cast("string"), sid)
    return (events.withColumn("sid_trim", sid)
            .withColumn("missing", missing)
            .withColumn("session_key", F.when(~missing, F.sha2(F.to_json(parts), 256))))


def validate(events, progress):
    ok = (C("source_id").isin(*sorted(SOURCES)) & C("event_type").isin(*EVENTS)
          & (F.length(F.trim("event_id")) > 0) & (F.length(F.trim("batch_id")) > 0)
          & (C("event_date") == F.to_date("event_time"))
          & (C("session_missing") == C("missing"))
          & (C("user_key") == F.concat("source_id", F.lit(":"), C("user_id").cast("string")))
          & (C("product_key") == F.concat("source_id", F.lit(":"), C("product_id").cast("string"))))
    require_empty(events.where(~F.coalesce(ok, F.lit(False))), "Invalid Silver event or key")
    require_empty(events.groupBy("event_id").count().where("count > 1"), "Duplicate event_id in Silver")
    require_empty(progress.groupBy("source_id").count().where("count > 1"), "Duplicate source_progress")
    require_empty(progress.where(C("source_id").isNull() | ~C("source_id").isin(*sorted(SOURCES))
                  | (C("coverage_start") > C("complete_through"))), "Invalid source_progress")


def ordered_events(prepared, batch_id=None):
    """Re-read full history of touched keys. A tie is never evidence of a strict step."""
    valid = prepared.where(~C("missing"))
    if batch_id is not None:
        touched = valid.where(C("batch_id") == batch_id).select("session_key").distinct()
        valid = valid.join(touched, "session_key", "left_semi")
    same = Window.partitionBy("session_key", "event_time")
    seq = Window.partitionBy("session_key").orderBy("event_time", "event_id")
    return (valid.withColumn("tie_size", F.count("*").over(same))
            .withColumn("event_position", F.row_number().over(seq))
            .withColumn("previous_time", F.lag("event_time").over(seq))
            .withColumn("previous_type", F.lag("event_type").over(seq))
            .withColumn("gap_seconds", C("event_time").cast("long") - C("previous_time").cast("long"))
            .withColumn("transition_valid", F.coalesce(
                (C("tie_size") == 1) & (F.lag("tie_size").over(seq) == 1)
                & (C("event_time") > C("previous_time")), F.lit(False))))


def session_frame(ordered, progress, batch_id):
    """ANA05 input frame in exact contract order. No persistent table mutations."""
    counts = [F.sum((C("event_type") == action).cast("long")).alias(name + "_count")
              for action, name in zip(EVENTS, ("view", "cart", "remove", "purchase"))]
    groups = ordered.groupBy("session_key", "source_id", "user_key").agg(
        F.min("event_time").alias("session_start"), F.max("event_time").alias("session_end"),
        F.count("*").alias("event_count"), *counts,
        F.countDistinct("product_key").alias("unique_products"))
    bounds = progress.select("source_id", "coverage_start", "complete_through")
    margin = F.expr("INTERVAL 30 MINUTES")
    done = ((C("session_start") >= C("coverage_start") + margin)
            & (C("session_end") + margin <= C("complete_through")))
    return (groups.join(F.broadcast(bounds), "source_id", "left")
            .withColumn("is_finalized", F.coalesce(done, F.lit(False)))
            .select("session_key", "source_id", "user_key", "session_start", "session_end",
                    F.to_date("session_start").alias("session_date"),
                    (C("session_end").cast("long") - C("session_start").cast("long")).alias("duration_seconds"),
                    "event_count", "view_count", "cart_count", "remove_count", "purchase_count",
                    "unique_products", (C("purchase_count") > 0).alias("has_purchase"),
                    "is_finalized", (~C("is_finalized")).alias("is_censored"),
                    F.lit(batch_id).alias("updated_batch_id")))


def inspect_batch(spark, batch_id):
    """Read a consistent Silver handoff under the starter single-writer rule."""
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("ANA04 requires UTC")
    events = prepare(spark.table("silver.fact_events"))
    progress = spark.table("silver.source_progress")
    batch = events.where(C("batch_id") == batch_id)
    row = batch.agg(F.count("*"), F.count("session_key"), F.countDistinct("source_id")).first()
    if row[0] == 0:
        raise ValueError("No Silver events for batch. Check TV2 readiness or empty-batch status.")
    if row[2] != 1:
        raise ValueError("One batch must have exactly one source")
    validate(events, progress)
    ordered = ordered_events(events, batch_id).persist()
    try:
        n, tied, transitions = ordered.agg(F.count("*"), F.count_if(C("tie_size") > 1),
                                             F.count_if("transition_valid")).first()
        frame = session_frame(ordered, progress, batch_id)
        ns, unique, total, final = frame.agg(F.count("*"), F.countDistinct("session_key"),
                                             F.sum("event_count"), F.count_if("is_finalized")).first()
        if ns != unique or (total or 0) != n or n < row[1]:
            raise RuntimeError("Session uniqueness or event reconciliation failed")
        return dict(batch_id=batch_id, batch_events=row[0], missing_session_events=row[0]-row[1],
                    history_events=n, tied_events=tied, transitions=transitions,
                    touched_sessions=ns, finalized=final, censored=ns-final)
    finally:
        ordered.unpersist()


def main():
    args = cli_args(__doc__)
    cfg = load_config(args.config)
    if cfg["analytics"]["session_timeout_minutes"] != 30 or cfg["analytics"]["strict_order"] is not True:
        raise ValueError("Expected v1.0 coverage margin and strict ordering")
    spark = get_spark(cfg, "clickflow-ana04")
    try:
        print(json.dumps(inspect_batch(spark, args.batch_id), sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
