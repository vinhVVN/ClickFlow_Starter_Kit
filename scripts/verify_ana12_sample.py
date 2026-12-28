"""Rehearse ANA12 on a small local Silver Parquet sample with a sessions-only baseline."""

import argparse
from datetime import date, timedelta
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from pyspark.sql import SparkSession, functions as F
from common.config_loader import load_config
from pipelines.sessions.reconstruct_sessions import prepare, session_frame
from pipelines.gold.build_gold_analytics import run_ana12


def verify(s, root, args):
    if (
        s.sparkContext.master != "local[2]"
        or s.conf.get("spark.sql.catalogImplementation") != "in-memory"
        or s.catalog.listDatabases()[1:]
        or s.catalog.listTables("default")
    ):
        raise RuntimeError("Requires a new private local Spark session")
    cfg = load_config(ROOT / "configs/local.yaml")
    cfg["storage"]["root"] = root.as_uri()
    for stmt in (
        (ROOT / "contracts/create_tables.sql").read_text().replace("${ROOT}", root.as_uri()).split(";")
    ):
        if stmt.strip():
            s.sql(stmt)
    data = s.read.parquet(Path(args.sample).resolve().as_uri())
    raw = data.where((F.col("event_date") >= args.start) & (F.col("event_date") < args.end))
    if raw.dtypes != s.table("silver.fact_events").dtypes:
        raise ValueError("Expected the Silver schema, in contract order")
    rows = raw.count()
    if not 0 < rows <= 1000000:
        raise ValueError("Use a small nonempty sample of at most one million events")
    raw.write.mode("append").insertInto("silver.fact_events")
    split = args.start + timedelta(days=1)
    s.sql(f"""INSERT INTO silver.source_progress
              SELECT DISTINCT source_id, timestamp'{args.start} 00:00:00',
                     timestamp'{split} 00:00:00', current_timestamp() FROM silver.fact_events""")
    first = prepare(raw.where(F.col("event_date") < split)).where("NOT missing")
    initial = session_frame(first, s.table("silver.source_progress"), "sample_day_one")
    initial.write.mode("append").insertInto("silver.fact_sessions")
    n_initial = s.table("silver.fact_sessions").count()
    s.sql(f"UPDATE silver.source_progress SET complete_through=timestamp'{args.end} 00:00:00'")
    batch = raw.where(F.col("event_date") >= split).agg(F.max("batch_id")).first()[0]
    if not n_initial or not batch:
        raise ValueError("Both periods must contain events")
    print("Sample", rows, "baseline sessions", n_initial, flush=True)
    report = run_ana12(s, batch, config=cfg)
    if report["published"] or len(report["staged"]) != 6 or s.table("gold.publish_state").count():
        raise AssertionError("TV3 must stage six outputs only")
    result = dict(
        start=str(args.start),
        end_exclusive=str(args.end),
        app=s.sparkContext.applicationId,
        initial_sessions=n_initial,
        events=rows,
        staged={},
        published=False,
    )
    for name in report["staged"]:
        frame = s.table(name)
        n = frame.where(F.col("run_id") == batch).count()
        if not n or n != frame.count() or s.table(name.replace("gold.", "gold.v_")).limit(1).count():
            raise AssertionError("Invalid staging or premature publication: " + name)
        result["staged"][name] = n
    for name in ("funnel_daily", "funnel_by_category", "product_performance"):
        sums = s.sql(
            "SELECT SUM(viewed_pairs), SUM(cart_after_view_pairs), "
            "SUM(purchased_after_cart_pairs) FROM gold." + name
        ).first()
        if list(sums) != result.setdefault("funnel", list(sums)):
            raise AssertionError("Inconsistent funnel totals: " + name)
    if s.table("gold.hourly_behavior").agg(F.sum("event_count")).first()[0] != rows:
        raise AssertionError("Event total mismatch")
    cart = s.sql(
        """SELECT sum(cart_pairs) AS carts, sum(abandoned_pairs) AS abandoned,
                     sum(purchased_after_any_cart_pairs) AS converted FROM gold.cart_abandonment"""
    ).first()
    if cart.carts != cart.abandoned + cart.converted:
        raise AssertionError("Invalid cart accounting")
    result.update(cart.asDict())
    result["sessions"] = s.table("silver.fact_sessions").count()
    result["pairs"] = s.table("silver.fact_session_products").count()
    result["products"] = s.table("silver.dim_products").count()
    result["finalized_pairs"] = report["finalized_pairs"]
    audit = s.sql((ROOT / "scripts/audit_session_handoff.sql").read_text()).collect()
    if not audit or any(r.result != "OK" for r in audit):
        raise AssertionError(audit)
    result["session_audit"] = [r.asDict() for r in audit]
    print("PASS ANA12_SAMPLE", json.dumps(result), flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sample", required=True)
    for opt in ("--start", "--end"):
        p.add_argument(opt, type=date.fromisoformat, required=True)
    args = p.parse_args()
    with TemporaryDirectory(prefix="tv3_sample_") as tmp:
        root = Path(tmp)
        s = (
            SparkSession.builder.appName("TV3-ANA12-sample")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", (root / "warehouse").as_uri())
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.databricks.delta.snapshotPartitions", 2)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        try:
            s.sparkContext.setLogLevel("ERROR")
            verify(s, root, args)
        finally:
            s.stop()
