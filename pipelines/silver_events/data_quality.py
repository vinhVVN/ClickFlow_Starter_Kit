"""ETL08: read Bronze, persist quarantine and per-batch data quality metrics.

Use the existing ETL07 classifier. Do not write fact_events, source_progress,
or advance the manifest. Local modes reuse the ETL06 fixture or ETL07 real pilot.
"""
import json
from pathlib import Path

from pyspark.sql import functions as F
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import require, check_bid, qualified
from common.silver_clean import read_ready, classify, split

QUARANTINE = "silver.quarantine_events"
METRICS = "silver.data_quality_metrics"
ROOT = Path(__file__).resolve().parents[2]


def resolve_input(config, batch_id):
    # A local run ID selects an existing, isolated ETL07 Lakehouse.
    if config["mode"] == "local" and batch_id.startswith(("local_", "pilot_")):
        fixture = batch_id.startswith("local_")
        prefix = "etl06_" if fixture else "etl07_real_"
        evidence = "fixture_preview.json" if fixture else "real_pilot_preview.json"
        scope = "REUSED_ETL06_LOCAL_FIXTURE" if fixture else "REAL_COSMETICS_LOCAL_PILOT"
        run = ROOT / "runtime" / (prefix + batch_id)
        lake, db = run / "lakehouse", run / "metastore_db"
        prior = json.loads((ROOT / "results/etl07" / evidence).read_text())
        require(lake.is_dir() and db.is_dir() and prior["task"] == "ETL07" and
                prior["status"] == "PASS" and prior["scope"] == scope and
                prior["lakehouse"] == lake.resolve().as_uri() and
                prior["manifest_status_unchanged"] is True,
                "ETL07 evidence and runtime do not match")
        if fixture:
            require(prior["fixture_assertions"] == "PASS" and
                    prior["spark_edge_cases"] == "PASS", "Fixture not fully tested")
        require(len(prior["batch_ids"]) == (7 if fixture else 1),
                "Unexpected batch count")
        config["storage"]["root"] = lake.resolve().as_uri()
        config["catalog"]["local_db"] = str(db.resolve())
        return prior["batch_ids"], prior
    check_bid(batch_id)
    return [batch_id], None


def create_local_targets(spark, config):
    # The isolated local Lakehouse already has Bronze tables. Reuse approved Silver DDL.
    sql = (ROOT / "contracts/create_tables.sql").read_text()
    sql = "\n".join(line for line in sql.splitlines() if not line.startswith("--"))
    prefixes = ("CREATE DATABASE IF NOT EXISTS silver",
                "CREATE TABLE IF NOT EXISTS " + QUARANTINE + " ",
                "CREATE TABLE IF NOT EXISTS " + METRICS + " ")
    statements = [s.strip() for s in sql.split(";") if s.strip().startswith(prefixes)]
    require(len(statements) == 3, "Missing approved ETL08 DDL")
    for stmt in statements:
        spark.sql(stmt.replace("${ROOT}", config["storage"]["root"]))


def assert_target(spark, config, name, schema):
    table = spark.table(name)
    expected = [(c["name"], c["type"].lower()) for c in schema["columns"]]
    require([(f.name, f.dataType.simpleString()) for f in table.schema] == expected,
            "Schema mismatch: " + name)
    detail = spark.sql("DESCRIBE DETAIL " + name).select("format", "location").first()
    location = config["storage"]["root"].rstrip("/") + "/" + schema["location"]
    require(detail["format"] == "delta" and
            qualified(spark, detail["location"]) == qualified(spark, location),
            "Wrong Delta location: " + name)


def build_metrics(classified):
    valid = F.col("_reason") == ""
    reasons = F.split(F.col("_reason"), r"\|")
    rules = {
        "VALID_EVENTS": valid,
        "REJECTED_EVENTS": ~valid,
        "VALID_PRICE_INVALID": valid & ~F.col("_price_valid"),
        "VALID_SESSION_MISSING": valid & F.col("_session_missing"),
        "CATEGORY_PARSE_ERROR": F.col("_category_parse_error"),
        "BRAND_UNKNOWN": F.col("_brand") == "unknown",
        "CATEGORY_UNKNOWN": F.col("_category_code") == "unknown",
    }
    for reason in ("SOURCE_STRUCTURE_ERROR", "INVALID_EVENT_TIME", "INVALID_EVENT_TYPE",
                   "INVALID_USER_ID", "INVALID_PRODUCT_ID"):
        rules[reason] = F.array_contains(reasons, reason)

    # Wide: one batch; sum boolean predicates (one row contributes 0 or 1).
    wide = classified.groupBy("batch_id", "source_id").agg(
        F.count("*").alias("input_records"),
        *[F.sum(F.when(condition, 1).otherwise(0)).cast("bigint").alias(name)
          for name, condition in rules.items()],
    )
    # Long: one batch x rule, matching the data_quality_metrics contract.
    long = wide.select("batch_id", "source_id", "input_records",
        F.explode(F.array(*[
            F.struct(F.lit(name).alias("rule_name"), F.col(name).alias("affected_records"))
            for name in rules
        ])).alias("metric"))
    return wide, long.select("batch_id", "source_id", "metric.rule_name",
                             "input_records", "metric.affected_records")


def verify_saved(spark, table, expected, bids, time_column, complete=False):
    # Compare actual vs expected business columns; timestamps are set on insert.
    actual = spark.table(table).where(F.col("batch_id").isin(*bids))
    if table == QUARANTINE:
        cross_batch = (spark.table(table).join(expected.select("event_id"), "event_id")
                       .where(F.col("batch_id").isNull() |
                              ~F.col("batch_id").isin(*bids)))
        require(not cross_batch.take(1), "Quarantine event ID in another batch")
    require(not actual.where(F.col(time_column).isNull()).take(1), "Missing timestamp: " + table)
    actual = actual.select(*expected.columns)
    # exceptAll detects unexpected values AND duplicate copies.
    require(not actual.exceptAll(expected).take(1), "Unexpected/conflicting rows: " + table)
    if complete:
        require(not expected.exceptAll(actual).take(1), "Missing rows: " + table)
    return actual.count()


def merge_new(spark, table, expected, time_column, on, before, total):
    # No update or overwrite: existing matching rows keep their original timestamps.
    if before == total:
        return
    view = "_etl08_" + table.split(".")[-1]
    expected.withColumn(time_column, F.current_timestamp()).createOrReplaceTempView(view)
    try:
        spark.sql(f"MERGE INTO {table} t USING {view} s ON {on} "
                  "WHEN NOT MATCHED THEN INSERT *")
    finally:
        spark.catalog.dropTempView(view)


def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    bids, prior = resolve_input(config, args.batch_id)
    spark = get_spark(config, "clickflow-etl08-data-quality")
    classified = rejected = metrics = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        expected_master = config["spark"]["master"]
        require(spark.sparkContext.master == expected_master, "Wrong Spark master")

        raw, manifests = read_ready(spark, config, bids)
        if prior is not None:
            create_local_targets(spark, config)
        schemas = json.loads((ROOT / "contracts/tables.json").read_text())["tables"]
        assert_target(spark, config, QUARANTINE, schemas[QUARANTINE])
        assert_target(spark, config, METRICS, schemas[METRICS])

        classified = classify(raw).cache()
        valid, rejected = split(classified)
        rejected = rejected.cache()
        summary, metrics = build_metrics(classified)
        metrics = metrics.cache()

        # Verify count per batch, not only the grand total.
        rows = [r.asDict() for r in summary.collect()]  # <= 7 aggregate rows
        manifest_n = {m["batch_id"]: m["record_count"] for m in manifests}
        require(len(rows) == len(manifest_n) and
                {r["batch_id"]: r["input_records"] for r in rows} == manifest_n and
                all(r["input_records"] == r["VALID_EVENTS"] + r["REJECTED_EVENTS"]
                    for r in rows), "Per-batch reconciliation failed")
        n = sum(manifest_n.values())
        v, q = valid.count(), rejected.count()
        require(n == v + q and
                v == sum(r["VALID_EVENTS"] for r in rows) and
                q == sum(r["REJECTED_EVENTS"] for r in rows), "Candidate count mismatch")
        require(not rejected.where(F.col("reason").isNull() |
                                   (F.length("reason") == 0) |
                                   F.col("raw_payload").isNull()).take(1),
                "Rejected event lacks traceability")
        # Compare per-source warnings/counts as well as total valid/rejected.
        field_map = {
            "input": "input_records", "valid": "VALID_EVENTS",
            "rejected": "REJECTED_EVENTS", "valid_price_invalid": "VALID_PRICE_INVALID",
            "valid_session_missing": "VALID_SESSION_MISSING",
            "category_parse_errors": "CATEGORY_PARSE_ERROR",
            "brand_unknown": "BRAND_UNKNOWN", "category_unknown": "CATEGORY_UNKNOWN",
        }
        totals = {}
        for row in rows:
            source_id = row["source_id"]
            entry = totals.setdefault(source_id, {"source_id": source_id,
                                                  **{k: 0 for k in field_map}})
            for key, rule in field_map.items():
                entry[key] += row[rule]
        by_source = [totals[key] for key in sorted(totals)]
        if prior is not None:
            require(prior["counts"] == {"input": n, "valid": v, "rejected": q} and
                    sorted(prior["by_source"], key=lambda r: r["source_id"]) == by_source,
                    "Counts or quality metrics do not match previous ETL07 evidence")
        m = metrics.count()
        require(m == 12 * len(bids), "Expected 12 metrics per batch")

        # Preflight both tables, then do two independent Delta MERGE transactions.
        q_before = verify_saved(spark, QUARANTINE, rejected, bids, "observed_at")
        m_before = verify_saved(spark, METRICS, metrics, bids, "measured_at")
        if any(x["status"] != "BRONZE_READY" for x in manifests):
            require(q_before == q and m_before == m, "Advanced manifest has incomplete DQ")
        merge_new(spark, QUARANTINE, rejected, "observed_at",
                  "t.event_id = s.event_id", q_before, q)
        merge_new(spark, METRICS, metrics, "measured_at",
                  "t.batch_id = s.batch_id AND t.rule_name = s.rule_name", m_before, m)

        q_after = verify_saved(spark, QUARANTINE, rejected, bids, "observed_at", True)
        m_after = verify_saved(spark, METRICS, metrics, bids, "measured_at", True)
        require(q_after == q and m_after == m, "Persisted row count mismatch")
        final_status = {r["batch_id"]: r["status"] for r in
                        spark.table("bronze.ingestion_manifest").where(F.col("batch_id").isin(*bids))
                        .select("batch_id", "status").collect()}
        require(final_status == {x["batch_id"]: x["status"] for x in manifests},
                "Manifest status changed")

        print("=== Quarantine: persisted rows ===")
        spark.table(QUARANTINE).where(F.col("batch_id").isin(*bids)).select(
            F.substring("event_id", 1, 12).alias("event_id_prefix"), "source_id",
            "reason", "observed_at").show(20, truncate=False)
        print("=== Data quality: persisted metrics by source/rule ===")
        spark.table(METRICS).where(F.col("batch_id").isin(*bids)).groupBy(
            "source_id", "rule_name").agg(F.sum("input_records").alias("input_records"),
                F.sum("affected_records").alias("affected_records")
            ).orderBy("source_id", "rule_name").show(24, truncate=False)
        print(f"ETL08_RECONCILIATION input={n} valid={v} rejected={q}")
        print(f"QUARANTINE before={q_before} inserted={q_after-q_before} after={q_after}")
        print(f"METRICS before={m_before} inserted={m_after-m_before} after={m_after}")
        print("ETL08_RESULT " + json.dumps({
            "task": "ETL08", "status": "PASS",
            "scope": prior["scope"] if prior else config["mode"].upper() + "_BATCH",
            "spark_app_id": spark.sparkContext.applicationId,
            "spark_version": spark.version, "lakehouse": config["storage"]["root"],
            "batch_ids": bids, "counts": {"input": n, "valid": v, "rejected": q},
            "by_source": by_source,
            "quarantine": {"before": q_before, "inserted": q_after-q_before, "after": q_after},
            "metrics": {"before": m_before, "inserted": m_after-m_before, "after": m_after},
            "manifest_status_unchanged": True, "fact_events_written": False,
        }, ensure_ascii=False), flush=True)
        print("ETL08_PASS", flush=True)
    finally:
        for df in (metrics, rejected, classified):
            if df is not None:
                df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
