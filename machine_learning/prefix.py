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
    purchases = (mapped.filter(F.col("event_type") == "purchase")
                 .groupBy("session_key").agg(F.min("event_time").alias("_first_purchase")))
    return prefixes_from_mapped(mapped, target_sessions, purchases, observation_windows)


def prefixes_from_mapped(mapped, target_sessions, purchases, observation_windows, *, cache=None):
    """Đầu vào đã kiểm tra. ML11 tái sử dụng thống kê purchase khi tính nhãn."""
    if len(observation_windows) == 1:
        def expand(frame):
            return frame.withColumn("observation_interaction_count", F.lit(observation_windows[0]))
    else:
        windows = mapped.sparkSession.createDataFrame(
            [(t,) for t in observation_windows], "observation_interaction_count int")

        def expand(frame):
            return frame.crossJoin(F.broadcast(windows))

    # Đếm theo timestamp: không cần chọn thứ tự giả trong nhóm đồng thời.
    counts = (mapped.select("session_key", "event_time", "event_type")
              .filter(F.col("event_type").isin(*INTERACTION_TYPES))
              .groupBy("session_key", "event_time").agg(F.count("*").alias("_n")))
    # Mỗi timestamp có ít nhất một tương tác: cutoff T không thể nằm sau
    # timestamp thứ T. Giữ nguyên _n của cả nhóm để vẫn phát hiện cutoff tie.
    # Top-K theo timestamp giảm đầu vào Window cumulative ở phiên rất dài;
    # không cắt event dùng cho popularity, kiểm tra coverage hoặc label.
    counts = (counts.withColumn("_timestamp_rank", F.row_number().over(
        Window.partitionBy("session_key").orderBy("event_time")))
        .filter(F.col("_timestamp_rank") <= max(observation_windows))
        .drop("_timestamp_rank"))
    cumulative = Window.partitionBy("session_key").orderBy("event_time").rowsBetween(
        Window.unboundedPreceding, Window.currentRow)
    counts = counts.withColumn("_after", F.sum("_n").over(cumulative))
    cutoffs = (expand(counts)
               .filter((F.col("observation_interaction_count") > F.col("_after") - F.col("_n"))
                       & (F.col("observation_interaction_count") <= F.col("_after")))
               .select("session_key", "observation_interaction_count",
                       F.col("event_time").alias("observation_time"),
                       F.col("_after").alias("_count_at_cutoff")))
    candidates = (expand(target_sessions)
                  .join(cutoffs, ["session_key", "observation_interaction_count"], "left")
                  .join(purchases, "session_key", "left"))
    candidates = candidates.withColumn("status", (
        F.when(F.col("split").isNull(), "no_valid_split")
        .when(F.col("observation_time").isNull(), "insufficient_interactions")
        .when(F.col("_first_purchase") <= F.col("observation_time"), "purchase_at_or_before_cutoff")
        .when(F.col("_count_at_cutoff") > F.col("observation_interaction_count"), "interaction_tie_at_cutoff")
        .otherwise("eligible")))
    if cache is not None:
        candidates = cache(candidates)
    audit = candidates.select("session_key", "source_id", "split", "observation_interaction_count",
                              "observation_time", "status")
    observations = candidates.filter(F.col("status") == "eligible").select(
        *target_sessions.columns, "observation_interaction_count", "observation_time")

    prefix = (mapped.join(observations.select(
        "session_key", "observation_interaction_count", "observation_time"), "session_key", "inner")
        .filter(F.col("event_time") <= F.col("observation_time")))
    # Dwell chỉ dùng timestamp kế tiếp KHÁC hiện tại và đã nằm trong prefix.
    grain = ["session_key", "observation_interaction_count"]
    # RANGE bắt đầu sau timestamp hiện tại 1 µs, bỏ qua mọi dòng đồng thời.
    later = (Window.partitionBy(*grain).orderBy(F.unix_micros("event_time"))
             .rangeBetween(1, Window.unboundedFollowing))
    prefix = prefix.withColumn("next_observed_event_time", F.min("event_time").over(later))
    return prefix.select(*mapped.columns, "observation_interaction_count", "observation_time",
                         "next_observed_event_time"), observations, audit
