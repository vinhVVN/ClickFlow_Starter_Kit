"""Gắn nhãn sau cutoff; giữ nguyên f14 và không tự chia lại session."""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, TimestampType

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, SOURCE_ID, TIMEZONE
from machine_learning.features import _schema, _unique, _reject
from machine_learning.popularity import _validate
from machine_learning.session_split import assign_session_split


def attach_purchase_labels(
    features: DataFrame,
    events: DataFrame,
    sessions: DataFrame,
    progress: DataFrame,
    event_sessions: DataFrame,
) -> DataFrame:
    """Trả toàn bộ feature/metadata + label INT và label_exclusion_reason.

    sessions là Silver gốc, chưa thêm split, có event_count để kiểm tra mapping
    đầy đủ. Các đầu vào phải thuộc cùng snapshot nhất quán. Không collect full
    data, không sửa vector, không ghi Delta. Có thể gọi lại để tính lại label.
    """
    if events.sparkSession.conf.get("spark.sql.session.timeZone") != TIMEZONE:
        raise ValueError("Spark session phải dùng timezone UTC")
    validate_label_inputs(features, sessions)
    _validate(events, "events", {
        "event_id": StringType, "source_id": StringType,
        "event_time": TimestampType, "event_type": StringType,
    }, ["event_id", "source_id"], "event_id")
    _validate(event_sessions, "event_sessions", {
        "event_id": StringType, "session_key": StringType,
    }, ["event_id", "session_key"], "event_id")
    _reject(events, F.col("event_time").isNull() | F.col("event_type").isNull(),
            "events: thiếu event_time/event_type")
    # Dùng lại cùng quy tắc coverage/finalization/split với pipeline feature.
    checked = assign_session_split(sessions, progress)
    state = _label_state(checked)
    mapped = (event_sessions.select("event_id", "session_key")
              .join(events.select("event_id", "source_id", "event_time", "event_type"), "event_id", "left")
              .join(state, "session_key", "left"))
    _reject(mapped, F.col("source_id").isNull() | F.col("_label_source").isNull()
            | (F.col("source_id") != F.col("_label_source")),
            "event_sessions: tham chiếu không tồn tại hoặc khác nguồn")
    _reject(mapped, (F.col("event_time") < F.col("_label_start"))
            | (F.col("event_time") > F.col("_label_end")),
            "event_sessions: event nằm ngoài thời gian phiên")
    return labels_from_outcomes(features, checked, session_outcomes(mapped))


def validate_label_inputs(features, sessions):
    _schema(features, "features", {
        "session_key": StringType, "source_id": StringType, "session_start": TimestampType,
        "observation_time": TimestampType, "observation_interaction_count": (IntegerType, LongType),
        "split": StringType, **{name: DoubleType for name in FEATURE_COLUMNS},
    })
    _unique(features, ["session_key", "observation_interaction_count"], "features")
    _schema(sessions, "sessions", {"event_count": LongType})
    _reject(sessions, F.col("event_count").isNull() | (F.col("event_count") <= 0),
            "sessions: event_count phải là số nguyên dương")
    _reject(features, F.col("source_id").isNull() | (F.col("source_id") != SOURCE_ID)
            | F.col("session_start").isNull() | F.col("observation_time").isNull()
            | (F.col("observation_time") < F.col("session_start"))
            | ~F.col("observation_interaction_count").isin(*OBSERVATION_WINDOWS),
            "features: nguồn, thời gian hoặc T không hợp lệ")
    if any(column.startswith("_label_") for column in features.columns):
        raise ValueError("features chứa tên cột tạm _label_")


def _label_state(checked):
    return checked.select(
        "session_key", F.col("source_id").alias("_label_source"),
        F.col("session_start").alias("_label_start"), F.col("session_end").alias("_label_end"),
        F.col("event_count").alias("_label_expected_count"),
        F.col("split").alias("_label_split"), F.col("split_exclusion_reason").alias("_label_reason"),
    )


def session_outcomes(mapped):
    """Chỉ dùng purchase để loại phiên đã mua và gắn nhãn sau cutoff."""
    return mapped.filter(F.col("source_id") == SOURCE_ID).groupBy("session_key", "source_id").agg(
        F.min(F.when(F.col("event_type") == "purchase", F.col("event_time"))).alias("_label_first_purchase"),
        F.count("*").alias("_label_actual_count"),
        F.min("event_time").alias("_label_actual_start"),
        F.max("event_time").alias("_label_actual_end"),
    )


def labels_from_outcomes(features, checked, outcomes, *, cache=None):
    base = features.drop("label", "label_exclusion_reason")
    state = _label_state(checked)
    joined = base.join(state, "session_key", "left").join(outcomes, ["session_key", "source_id"], "left")
    if cache is not None:
        joined = cache(joined)
    stale = ((F.col("source_id") != F.col("_label_source"))
             | (F.col("session_start") != F.col("_label_start"))
             | (F.col("observation_time") > F.col("_label_end")))
    if "session_end" in base.columns:
        _schema(base, "features", {"session_end": TimestampType})
        stale = stale | ~F.col("session_end").eqNullSafe(F.col("_label_end"))
    _reject(joined, F.col("_label_source").isNotNull() & stale,
            "Feature không còn khớp session; cần tạo lại feature")
    _reject(joined, F.col("_label_first_purchase") <= F.col("observation_time"),
            "Phát hiện purchase trước/tại cutoff; cần tạo lại prefix")

    reason = (F.when(F.col("_label_source").isNull(), "missing_session")
              .when(F.col("_label_split").isNull(), F.coalesce(F.col("_label_reason"), F.lit("no_valid_split")))
              .when(F.col("split").isNull() | (F.col("split") != F.col("_label_split")), "split_not_current")
              .when(F.col("_label_actual_count").isNull()
                    | (F.col("_label_actual_count") != F.col("_label_expected_count"))
                    | ~F.col("_label_actual_start").eqNullSafe(F.col("_label_start"))
                    | ~F.col("_label_actual_end").eqNullSafe(F.col("_label_end")), "incomplete_session_events")
              .otherwise(F.lit(None).cast("string")))
    result = joined.withColumn("label_exclusion_reason", reason).withColumn(
        "label", F.when(F.col("label_exclusion_reason").isNull(),
                        F.when(F.col("_label_first_purchase").isNotNull(), 1).otherwise(0))
        .otherwise(F.lit(None)).cast("int"))
    # Không xuất cột purchase tương lai vào bảng feature.
    return result.select(*base.columns, "label", "label_exclusion_reason")
