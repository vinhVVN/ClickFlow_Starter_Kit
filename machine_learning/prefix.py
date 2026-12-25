"""Prefix huấn luyện EPP từ session có sẵn, theo logic notebook v4."""

from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import StringType, TimestampType

from machine_learning.config import (
    INTERACTION_TYPES, OBSERVATION_WINDOWS, SOURCE_ID, SPLIT_WINDOWS, TIMEZONE,
)
from machine_learning.popularity import _validate


def _prepare_inputs(events, sessions, event_sessions):
    """Kiểm tra đầu vào và lấy event Cosmetics theo mapping, không chia session."""
    if events.sparkSession.conf.get("spark.sql.session.timeZone") != TIMEZONE:
        raise ValueError("Spark session phải dùng spark.sql.session.timeZone=UTC")
    _validate(events, "events", {
        "event_id": StringType, "source_id": StringType,
        "event_time": TimestampType, "event_type": StringType,
    }, ["event_id", "source_id"], "event_id")
    _validate(sessions, "sessions", {
        "session_key": StringType, "source_id": StringType,
        "session_start": TimestampType, "split": StringType,
    }, ["session_key", "source_id"], "session_key")
    _validate(event_sessions, "event_sessions", {
        "event_id": StringType, "session_key": StringType,
    }, ["event_id", "session_key"], "event_id")
    reserved = {
        "observation_interaction_count", "observation_time", "next_observed_event_time",
        "_session_source", "_session_start", "_first_purchase", "_count_at_cutoff", "status",
    }
    if reserved.intersection(sessions.columns) or (reserved | {"session_key"}).intersection(events.columns):
        raise ValueError("Đầu vào chứa cột dành riêng cho epp_prefix")
    if events.filter(F.col("event_time").isNull() | F.col("event_type").isNull()).limit(1).count():
        raise ValueError("events: thiếu event_time/event_type")
    if sessions.filter(F.col("session_start").isNull()).limit(1).count():
        raise ValueError("sessions: thiếu session_start")
    names = [name for name, _, _ in SPLIT_WINDOWS]
    if sessions.filter(F.col("split").isNotNull() & ~F.col("split").isin(names)).limit(1).count():
        raise ValueError("sessions: split phải là train/validation/test hoặc NULL")

    mapped = (event_sessions.select("event_id", "session_key")
              .join(events, "event_id", "left")
              .join(sessions.select(
                  "session_key", F.col("source_id").alias("_session_source"),
                  F.col("session_start").alias("_session_start")), "session_key", "left"))
    if mapped.filter(F.col("source_id").isNull() | F.col("_session_source").isNull()
                     | (F.col("source_id") != F.col("_session_source"))).limit(1).count():
        raise ValueError("event_sessions: tham chiếu không tồn tại hoặc khác nguồn")
    if mapped.filter(F.col("event_time") < F.col("_session_start")).limit(1).count():
        raise ValueError("event_sessions: event xảy ra trước session_start được bàn giao")
    return (mapped.filter(F.col("source_id") == SOURCE_ID)
            .select(*events.columns, "session_key")), sessions.filter(F.col("source_id") == SOURCE_ID)


def build_prefixes(
    events: DataFrame,
    sessions: DataFrame,
    event_sessions: DataFrame,
    observation_windows: tuple[int, ...] = OBSERVATION_WINDOWS,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Trả (prefix_events, observations, audit), mặc định Cosmetics T=2..8.

    observation_windows=(5,) chỉ dựng observation T=5 ngay từ đầu.

    sessions nhận đầu ra assign_session_split; mapping phải chứa đủ event của
    các phiên cần tính. Prefix chỉ giữ split hợp lệ như notebook huấn luyện.
    Không gán label, không ghi Delta, không dùng event_id làm thứ tự hành vi.
    Audit gồm cả phiên split=NULL hoặc thiếu tương tác, mỗi phiên × T một dòng.
    """
    if (not observation_windows or len(set(observation_windows)) != len(observation_windows)
            or any(type(t) is not int or t not in OBSERVATION_WINDOWS
                   for t in observation_windows)):
        raise ValueError("observation_windows phải chứa các T duy nhất trong 2..8")
    mapped, target_sessions = _prepare_inputs(events, sessions, event_sessions)
    windows = events.sparkSession.createDataFrame(
        [(t,) for t in observation_windows], "observation_interaction_count int")

    # Đếm theo timestamp: không cần chọn thứ tự giả trong nhóm đồng thời.
    counts = (mapped.filter(F.col("event_type").isin(*INTERACTION_TYPES))
              .groupBy("session_key", "event_time").agg(F.count("*").alias("_n")))
    cumulative = Window.partitionBy("session_key").orderBy("event_time").rowsBetween(
        Window.unboundedPreceding, Window.currentRow)
    counts = counts.withColumn("_after", F.sum("_n").over(cumulative))
    cutoffs = (counts.crossJoin(F.broadcast(windows))
               .filter((F.col("observation_interaction_count") > F.col("_after") - F.col("_n"))
                       & (F.col("observation_interaction_count") <= F.col("_after")))
               .select("session_key", "observation_interaction_count",
                       F.col("event_time").alias("observation_time"),
                       F.col("_after").alias("_count_at_cutoff")))
    purchases = (mapped.filter(F.col("event_type") == "purchase")
                 .groupBy("session_key").agg(F.min("event_time").alias("_first_purchase")))
    candidates = (target_sessions.crossJoin(F.broadcast(windows))
                  .join(cutoffs, ["session_key", "observation_interaction_count"], "left")
                  .join(purchases, "session_key", "left"))
    candidates = candidates.withColumn("status", (
        F.when(F.col("split").isNull(), "no_valid_split")
        .when(F.col("observation_time").isNull(), "insufficient_interactions")
        .when(F.col("_first_purchase") <= F.col("observation_time"), "purchase_at_or_before_cutoff")
        .when(F.col("_count_at_cutoff") > F.col("observation_interaction_count"), "interaction_tie_at_cutoff")
        .otherwise("eligible")))
    audit = candidates.select("session_key", "source_id", "split", "observation_interaction_count",
                              "observation_time", "status")
    observations = candidates.filter(F.col("status") == "eligible").select(
        *target_sessions.columns, "observation_interaction_count", "observation_time")

    prefix = (mapped.join(observations.select(
        "session_key", "observation_interaction_count", "observation_time"), "session_key", "inner")
        .filter(F.col("event_time") <= F.col("observation_time")))
    # Dwell chỉ dùng timestamp kế tiếp KHÁC hiện tại và đã nằm trong prefix.
    grain = ["session_key", "observation_interaction_count"]
    times = prefix.select(*grain, "event_time").distinct()
    times = times.withColumn("next_observed_event_time", F.lead("event_time").over(
        Window.partitionBy(*grain).orderBy("event_time")))
    prefix = prefix.join(times, grain + ["event_time"], "left").select(
        *events.columns, "session_key", "observation_interaction_count", "observation_time",
        "next_observed_event_time")
    return prefix, observations, audit
