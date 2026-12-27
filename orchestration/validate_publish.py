"""ETL12-B guarded ANA12/publish and optional ML11/14. Training remains separate."""
from __future__ import annotations

from datetime import date, timedelta
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orchestration.discover_batch import BID, load_context, same_route

EVENTS = "silver.fact_events"
PROGRESS = "silver.source_progress"
MANIFEST = "bronze.ingestion_manifest"
POINTER = "gold.publish_state"

KEYS = {
    "funnel_daily": ["source_id", "session_date"],
    "funnel_by_category": ["source_id", "session_date", "category_code"],
    "cart_abandonment": ["source_id", "session_date", "category_code"],
    "product_performance": ["source_id", "session_date", "product_key"],
    "customer_journey": ["source_id", "from_event", "to_event"],
    "hourly_behavior": ["source_id", "event_date", "hour_of_day", "event_type"],
}
FUNNEL = ("funnel_daily", "funnel_by_category", "product_performance")
FUNNEL_COUNTS = ("viewed_pairs", "cart_after_view_pairs", "purchased_after_cart_pairs",
                 "direct_purchase_pairs")
POLICY = "epp_v4_cosmetics_t05"


def pointer_action(current, target, previous):
    """No insert or rollback: ETL12-A must already have created the pointer."""
    if current == target:
        return "ALREADY_PUBLISHED"
    if current not in previous:
        raise RuntimeError("Current business pointer does not belong to the preceding day")
    return "ADVANCE"


def pointer(spark):
    rows = (spark.table(POINTER).where("stream_name = 'business'")
            .select("run_id").take(2))
    if len(rows) != 1 or not BID.fullmatch(rows[0]["run_id"] or ""):
        raise RuntimeError("Expected exactly one valid existing business pointer")
    return rows[0]["run_id"]


def versions(spark, names):
    return {n: spark.sql("DESCRIBE HISTORY " + n + " LIMIT 1").first()["version"] for n in names}


def verify_route(spark, ctx, batch):
    from pyspark.sql import functions as F

    m = ctx["marker"]
    if batch != m["anchor"]:
        raise RuntimeError("Batch ID is not the verified route anchor")
    day = ctx["day"]
    lo, hi = m["range"]
    end = (date.fromisoformat(hi) + timedelta(days=1)).isoformat()
    progress = spark.table(PROGRESS).select(
        "source_id",
        F.date_format("coverage_start", "yyyy-MM-dd HH:mm:ss").alias("start"),
        F.date_format("complete_through", "yyyy-MM-dd HH:mm:ss").alias("end")).collect()
    if len(progress) != 1 or tuple(progress[0]) != (
            "cosmetics", "2019-10-01 00:00:00", end + " 00:00:00"):
        raise RuntimeError("Silver coverage differs from this exact approved day")

    bids = list(m["batches"])
    records = (spark.table(MANIFEST).where(F.col("batch_id").isin(bids))
               .select("batch_id", "source_id", "source_file_id", "event_date",
                       "ingestion_mode", "record_count", "status").collect())
    if len(records) != len(bids) or len({r.batch_id for r in records}) != len(bids):
        raise RuntimeError("Missing or duplicate route manifest entries")
    for r in records:
        if (r.source_id != "cosmetics" or r.source_file_id != m["source_file_id"]
                or not lo <= str(r.event_date) <= hi or r.ingestion_mode != m["mode"]
                or r.record_count != m["batches"][r.batch_id]
                or r.status not in ("SILVER_READY", "PUBLISHED")):
            raise RuntimeError("Manifest does not match committed route")
    selected = spark.table(EVENTS).where(F.col("batch_id").isin(bids))
    if selected.where((F.col("source_id") != "cosmetics") | F.col("source_id").isNull()
                      | F.col("event_date").isNull() | (F.col("event_date") < lo)
                      | (F.col("event_date") > hi)).take(1):
        raise RuntimeError("Silver route contains rows outside approved source/dates")
    valid = {r.batch_id: r.n for r in selected.groupBy("batch_id")
             .agg(F.count("*").alias("n")).collect()}
    rejected = {r.batch_id: r.n for r in spark.table("silver.quarantine_events")
                .where(F.col("batch_id").isin(bids)).groupBy("batch_id")
                .agg(F.countDistinct("event_id").alias("n")).collect()}
    if valid.get(batch, 0) <= 0:
        raise RuntimeError("ANA12 needs an anchor containing a valid Silver event")
    if any(valid.get(b, 0) + rejected.get(b, 0) != m["batches"][b] for b in bids):
        raise RuntimeError("Silver/quarantine counts do not reconcile to route manifest")
    all_rows = spark.table(EVENTS).agg(
        F.count("*").alias("n"),
        F.count_if(F.col("source_id").isNull() | (F.col("source_id") != "cosmetics")
                   | F.col("event_date").isNull() | (F.col("event_date") < "2019-10-01")
                   | (F.col("event_date") >= end)).alias("outside")).first()
    if all_rows.outside != 0:
        raise RuntimeError("Silver contains events outside approved full snapshot")
    if day == "REPLAY":
        all_rejected = (spark.table("silver.quarantine_events").where("source_id='cosmetics'")
                        .select("event_id").distinct().count())
        if all_rows.n + all_rejected != 20692840:
            raise RuntimeError("Full five-month Silver/quarantine total mismatch")
    print("ETL12B_ROUTE_RECONCILED " + json.dumps(
        {"day": day, "valid": sum(valid.values()), "rejected": sum(rejected.values()),
         "full_silver": all_rows.n}), flush=True)
    return all_rows.n


def audit_gold(spark, batch, total):
    from pyspark.sql import functions as F

    report, sums = {}, {}
    for name, keys in KEYS.items():
        df = spark.table("gold." + name).where(F.col("run_id") == batch)
        grouped = df.groupBy(*keys).agg(F.count("*").alias("n"))
        bad_key = (F.col("source_id") != "cosmetics") | (F.col("n") != 1)
        for key in keys:
            bad_key = bad_key | F.col(key).isNull()
        r = grouped.agg(F.sum("n").alias("rows"), F.count_if(bad_key).alias("bad")).first()
        if not r.rows or r.bad:
            raise RuntimeError("Empty snapshot, wrong source or invalid grain: " + name)
        report[name] = r.rows
        if name in FUNNEL:
            bad = (F.col("viewed_pairs") < F.col("cart_after_view_pairs")) | (
                   F.col("cart_after_view_pairs") < F.col("purchased_after_cart_pairs"))
            for col in FUNNEL_COUNTS:
                bad = bad | F.col(col).isNull() | (F.col(col) < 0)
            for numerator, denominator, ratio in (
                ("cart_after_view_pairs", "viewed_pairs", "view_to_cart_rate"),
                ("purchased_after_cart_pairs", "cart_after_view_pairs", "cart_to_purchase_rate"),
                ("purchased_after_cart_pairs", "viewed_pairs", "conversion_rate"),
            ):
                expected = F.when(F.col(denominator) > 0, F.col(numerator) / F.col(denominator))
                # Same expression as TV3, including null for zero denominator.
                bad = bad | ~F.col(ratio).eqNullSafe(expected)
            a = df.agg(F.count_if(bad).alias("bad"),
                       *(F.sum(c).alias(c) for c in FUNNEL_COUNTS)).first()
            if a.bad:
                raise RuntimeError("Invalid funnel counts or rates: " + name)
            sums[name] = tuple(a[c] for c in FUNNEL_COUNTS)
        elif name == "cart_abandonment":
            bad = (F.col("cart_pairs") != F.col("purchased_after_any_cart_pairs") +
                   F.col("abandoned_pairs"))
            for col in ("cart_pairs", "purchased_after_any_cart_pairs", "abandoned_pairs", "remove_pairs"):
                bad = bad | F.col(col).isNull() | (F.col(col) < 0)
            expected = F.when(F.col("cart_pairs") > 0, F.col("abandoned_pairs") / F.col("cart_pairs"))
            if df.where(bad | ~F.col("abandonment_rate").eqNullSafe(expected)).limit(1).count():
                raise RuntimeError("Cart counts or rate mismatch")
        elif name == "hourly_behavior":
            if df.agg(F.sum("event_count")).first()[0] != total:
                raise RuntimeError("Gold hourly events differ from full Silver")
    if len(set(sums.values())) != 1:
        raise RuntimeError("Daily/category/product funnel totals differ")
    print("ETL12B_GOLD_AUDIT " + json.dumps({"run_id": batch, "rows": report,
         "funnel_totals": list(sums["funnel_daily"])}), flush=True)
    return report


def verify_views(spark, batch, counts):
    from pyspark.sql import functions as F
    for name, expected in counts.items():
        row = spark.table("gold.v_" + name).agg(
            F.count("*").alias("n"), F.min("run_id").alias("lo"),
            F.max("run_id").alias("hi"), F.count("run_id").alias("non_null")).first()
        if row.n != expected or row.non_null != expected or row.lo != batch or row.hi != batch:
            raise RuntimeError("Published view does not match snapshot: " + name)


def business(spark, cfg, ctx, batch):
    from pipelines.sessions.analytics_runtime import guard
    from pipelines.gold.build_gold_analytics import run_ana12

    fast = os.environ.get("CLICKFLOW_ANA12_FAST_V2") == "1"
    checked_tables = set() if fast else None
    guard(spark, batch, cfg, [EVENTS, PROGRESS, MANIFEST, POINTER,
                              "silver.quarantine_events", *("gold." + n for n in KEYS)],
          checked_tables=checked_tables)
    stable = versions(spark, (EVENTS, PROGRESS, MANIFEST))
    total = verify_route(spark, ctx, batch)
    current = pointer(spark)
    action = pointer_action(current, batch, ctx["previous_batches"])
    if action == "ADVANCE":
        route_batches = tuple(ctx["marker"]["batches"]) if fast else None
        print("ETL12B_ANA12_MODE " + ("FAST_V2" if fast else "LEGACY"), flush=True)
        print("ETL12B_ANA12 " + json.dumps(run_ana12(
            spark, batch, config=cfg, route_batches=route_batches,
            checked_tables=checked_tables)), flush=True)
    else:
        print("ETL12B_ANA12_SKIP: snapshot already published", flush=True)

    counts = audit_gold(spark, batch, total)
    # Fail before switching if a business view is missing or its projection differs.
    for name in KEYS:
        if spark.table("gold.v_" + name).dtypes != spark.table("gold." + name).dtypes:
            raise RuntimeError("Business view schema mismatch: " + name)
    if versions(spark, stable) != stable or pointer(spark) != current:
        raise RuntimeError("Silver, manifest or pointer changed during business staging")
    same_route(ctx, load_context(ctx["day"], require_done=True))

    if action == "ADVANCE":
        # IDs were checked against the stable batch pattern; no arbitrary SQL input.
        spark.sql(f"""UPDATE {POINTER} SET run_id='{batch}', published_at=current_timestamp()
                      WHERE stream_name='business' AND run_id='{current}'""").collect()
    if pointer(spark) != batch:
        raise RuntimeError("Publish pointer was not committed to the expected run")
    verify_views(spark, batch, counts)
    # Recoverable post-publish step; should a retry be needed, the same pointer is
    # recognized and ANA12's immutable published snapshot is not overwritten.
    ids = ",".join("'" + b + "'" for b in ctx["marker"]["batches"])
    spark.sql(f"""UPDATE {MANIFEST} SET status='PUBLISHED'
                  WHERE batch_id IN ({ids}) AND status='SILVER_READY'""").collect()
    states = spark.sql(f"SELECT batch_id,status FROM {MANIFEST} WHERE batch_id IN ({ids})").collect()
    if len(states) != len(ctx["marker"]["batches"]) or any(r.status != "PUBLISHED" for r in states):
        raise RuntimeError("Post-publish manifest transition incomplete")
    print("ETL12B_BUSINESS_PASS " + json.dumps(
        {"run_id": batch, "action": action, "full_silver": total, "views": counts}), flush=True)


def ml(spark, cfg, ctx, batch):
    from pyspark.sql import functions as F
    from pipelines.sessions.analytics_runtime import guard
    from machine_learning.registry import load_active_epp_model
    from machine_learning.jobs.build_purchase_features import run_ml11
    from machine_learning.jobs.predict_model import run_ml14

    required = (EVENTS, PROGRESS, MANIFEST, POINTER, "silver.quarantine_events",
                "silver.fact_sessions", "gold.purchase_features",
                "gold.purchase_predictions", "gold.model_registry")
    guard(spark, batch, cfg, required)
    if cfg["ml"]["source_id"] != "cosmetics" or cfg["ml"]["observation_events"] != 5 or cfg["ml"]["policy_version"] != POLICY:
        raise RuntimeError("Incorrect production ML configuration")
    stable = versions(spark, (EVENTS, PROGRESS, MANIFEST, "silver.fact_sessions",
                               POINTER, "gold.model_registry"))
    verify_route(spark, ctx, batch)
    if pointer(spark) != batch:
        raise RuntimeError("Business snapshot must be published before ML")
    # Fail before modifying features if TV4 has not migrated schema or activated a model.
    from machine_learning.gold_writer import GOLD_COLUMNS
    if tuple(spark.table("gold.purchase_features").columns) != GOLD_COLUMNS:
        raise RuntimeError("TV4 feature schema migration not verified")
    _, active = load_active_epp_model(spark, POLICY, 5)
    summary = run_ml11(spark, batch, observation_t=5, policy_version=POLICY,
                       stable_full_snapshot=True)
    if versions(spark, stable) != stable:
        raise RuntimeError("Silver/Session/business/model registry changed during feature build")
    same_route(ctx, load_context(ctx["day"], require_done=True))
    rows, model = run_ml14(spark, batch, policy_version=POLICY, observation_t=5)
    if model != active["model_version"] or rows <= 0 or rows != summary["feature_count"]:
        raise RuntimeError("Prediction/model mismatch")
    visible = (spark.table("gold.v_purchase_predictions")
               .where((F.col("source_id") == "cosmetics") & (F.col("model_version") == model))
               .agg(F.count("*").alias("n"), F.countDistinct("feature_id").alias("unique")).first())
    if visible.n != rows or visible.unique != rows or versions(spark, stable) != stable:
        raise RuntimeError("Prediction view or stable-snapshot verification failed")
    print("ETL12B_ML_PASS " + json.dumps({"run_id": batch, "model_version": model,
        "features": summary["feature_count"], "predictions": rows}), flush=True)


def replay_preflight(spark, cfg, ctx, batch):
    """Read-only before sending reserved events: require preceding Gold and coverage."""
    from pyspark.sql import functions as F
    from pipelines.sessions.analytics_runtime import guard
    if ctx["day"] != "REPLAY" or batch != ctx["marker"]["anchor"] or ctx["bronze_silver_done"]:
        raise RuntimeError("Invalid replay preflight context")
    guard(spark, ctx["previous_batches"][0], cfg, [EVENTS, PROGRESS, MANIFEST, POINTER])
    if pointer(spark) not in ctx["previous_batches"]:
        raise RuntimeError("Publish day 27 Gold before opening Replay")
    rows = spark.table(PROGRESS).where("source_id='cosmetics'").select(
        F.date_format("coverage_start", "yyyy-MM-dd HH:mm:ss"),
        F.date_format("complete_through", "yyyy-MM-dd HH:mm:ss")).take(2)
    if len(rows) != 1 or tuple(rows[0]) != ("2019-10-01 00:00:00", "2020-02-28 00:00:00"):
        raise RuntimeError("Replay requires complete incremental coverage")
    print("REPLAY_PREFLIGHT_RESULT " + json.dumps({"anchor": batch, "coverage": "2020-02-28"}), flush=True)
    print("REPLAY_PREFLIGHT_PASS", flush=True)


def main():
    from common.config_loader import cli_args, load_config
    from common.spark_session import get_spark

    args = cli_args(__doc__)
    cfg = load_config(args.config)
    if cfg["mode"] != "cluster":
        raise RuntimeError("ETL12-B production entrypoint requires cluster config")
    step = os.environ["CLICKFLOW_ETL12B_STEP"]
    if step not in ("business", "ml", "replay_preflight"):
        raise RuntimeError("Invalid ETL12-B step")
    expected = json.loads(os.environ["CLICKFLOW_ETL12B_CONTEXT"])
    ctx = same_route(expected, load_context(expected["day"], require_done=step != "replay_preflight"))
    spark = get_spark(cfg, "clickflow-etl12b-" + step)
    try:
        {"business": business, "ml": ml, "replay_preflight": replay_preflight}[step](spark, cfg, ctx, args.batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
