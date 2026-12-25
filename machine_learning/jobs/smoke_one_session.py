"""Read-only T=5 smoke on at most 10 complete sessions from the first data day.

Uses the approved 100-batch snapshot. No full-snapshot count or Gold writes.
First-day sessions have zero prior-day popularity under the configured history
start, so this test does not validate nonzero historical popularity.
"""

import json
import math

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from machine_learning.config import FEATURE_COLUMNS
from machine_learning.features import build_features
from machine_learning.labels import attach_purchase_labels
from machine_learning.popularity import build_daily_popularity
from machine_learning.prefix import build_prefixes
from machine_learning.session_adapter import build_event_sessions, SESSION_TRIM_REGEX
from machine_learning.session_split import assign_session_split


def small(frame, cap):
    """Materialize only a bounded sample, breaking the remote scan lineage."""
    rows = frame.limit(cap + 1).collect()
    if len(rows) > cap:
        raise RuntimeError(f"Sample vượt giới hạn {cap} dòng")
    return frame.sparkSession.createDataFrame(rows, frame.schema)


def sample_inputs(spark):
    progress = small(spark.sql(
        "SELECT * FROM silver.source_progress VERSION AS OF 2 "
        "WHERE source_id = 'cosmetics'"), 1)
    bounds = progress.selectExpr("CAST(coverage_start AS STRING)",
                                 "CAST(complete_through AS STRING)").collect()
    if [tuple(row) for row in bounds] != [("2019-10-01 00:00:00", "2019-11-02 00:00:00")]:
        raise RuntimeError("Snapshot coverage khác bản bàn giao")
    sessions = spark.sql("""
        SELECT * FROM silver.fact_sessions VERSION AS OF 2
        WHERE source_id = 'cosmetics' AND session_date = DATE '2019-10-01'
          AND session_start >= TIMESTAMP '2019-10-01 00:30:00'
          AND session_end < TIMESTAMP '2019-10-02 00:00:00'
          AND is_finalized = true AND is_censored = false
          AND event_count BETWEEN 6 AND 100
          AND view_count + cart_count + remove_count >= 5
        LIMIT 10
    """)
    sessions = small(sessions, 10)
    keys = [r.session_key for r in sessions.select("session_key").collect()]
    if not keys:
        raise RuntimeError("Không có phiên phù hợp trong ngày đầu")
    events = spark.sql("""
        SELECT * FROM silver.fact_events VERSION AS OF 10
        WHERE source_id = 'cosmetics' AND event_date = DATE '2019-10-01'
    """)
    sid = F.regexp_replace(F.col("user_session"), SESSION_TRIM_REGEX, "")
    key = F.sha2(F.to_json(F.array("source_id", F.col("user_id").cast("string"), sid)), 256)
    events = small(events.filter(key.isin(keys)), 1000)
    print("SMOKE_INPUT", json.dumps({"sessions": len(keys),
          "max_events": 1000, "T": 5, "day": "2019-10-01"}), flush=True)
    return events, sessions, progress


def run_sample(events, sessions, progress):
    mapping = small(build_event_sessions(events, sessions), 1000)
    split = small(assign_session_split(sessions, progress), 10)
    popularity = small(build_daily_popularity(events, sessions, mapping), 1000)
    prefix, observations, audit = build_prefixes(
        events, split, mapping, observation_windows=(5,))
    audit.show(10, truncate=False)
    prefix = small(prefix, 50)
    observations = small(observations, 10)
    features = small(build_features(prefix, observations, popularity), 10)
    labeled = small(attach_purchase_labels(features, events, sessions, progress, mapping), 10)
    for name in FEATURE_COLUMNS:
        if not isinstance(labeled.schema[name].dataType, DoubleType):
            raise RuntimeError(f"Sai kiểu feature {name}")
    rows = labeled.orderBy("session_key").limit(1).collect()
    if not rows:
        raise RuntimeError("Mẫu không có observation T=5 hợp lệ; xem audit, không báo PASS")
    row = rows[0]
    if row.label is None or row.label_exclusion_reason is not None:
        raise RuntimeError("Phiên mẫu thiếu sự kiện hoặc chưa đủ điều kiện nhãn")
    vector = [row[name] for name in FEATURE_COLUMNS]
    if any(value is not None and (not math.isfinite(value) or value < 0) for value in vector):
        raise RuntimeError("Feature mẫu có giá trị không hữu hạn hoặc âm")
    if row.view_count + row.cart_event_count + row.remove_from_cart_event_count != 5:
        raise RuntimeError("Tổng tương tác prefix khác 5")
    if any(value not in (None, 0.0) for value in
           (row.max_product_popularity, row.min_product_popularity)):
        raise RuntimeError("Popularity ngày đầu phải bằng 0")
    output = labeled.filter(F.col("session_key") == row.session_key)
    output.select("session_key", "observation_time", "observation_interaction_count",
                  "split", *FEATURE_COLUMNS, "label", "label_exclusion_reason").show(
                      1, truncate=False, vertical=True)
    prefix.filter(F.col("session_key") == row.session_key).select(
        "event_id", "event_time", "event_type", "product_id", "category_id"
    ).orderBy("event_time", "event_id").show(5, truncate=False)
    print("ONE_SESSION_SMOKE_PASS: schema, T=5, label eligibility; first-day popularity only", flush=True)
    return row


def main():
    args = cli_args("Read-only small sample T=5 smoke")
    config = load_config(args.config)
    config["spark"]["shuffle_partitions"] = 2
    spark = get_spark(config, "TV4-T5-Small-Sample")
    try:
        spark.sparkContext.setLogLevel("WARN")
        print("APPLICATION ID", spark.sparkContext.applicationId, flush=True)
        run_sample(*sample_inputs(spark))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
