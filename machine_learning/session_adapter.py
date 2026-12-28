"""Tạo mapping event_id → session_key theo đúng khóa của TV3."""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import BooleanType, LongType, StringType

from machine_learning.features import _reject
from machine_learning.popularity import _validate
from machine_learning.config import TIMEZONE

# Tương đương str.strip() của TV3, gồm whitespace Unicode và control-space.
SESSION_TRIM_REGEX = r"(?U)^[\s\x1c-\x1f]+|[\s\x1c-\x1f]+$"


def build_event_sessions(events: DataFrame, sessions: DataFrame) -> DataFrame:
    """Trả mapping Spark DataFrame gồm `event_id`, `session_key`.

    Công thức khóa phải giống ANA04/ANA05 của TV3. Event thiếu user_session
    được giữ ngoài mapping; không tự tạo session. Hàm chỉ nối event vào
    `fact_sessions` đã bàn giao và fail nếu khóa không tồn tại hoặc khác nguồn.
    """
    derived = derive_event_keys(events)
    _validate(sessions, "fact_sessions", {
        "session_key": StringType, "source_id": StringType,
    }, ["session_key", "source_id"], "session_key")

    links = (derived.join(
        sessions.select(
            "session_key", F.col("source_id").alias("session_source")),
        "session_key", "left",
    ))
    _reject(
        links,
        F.col("session_source").isNull()
        | (F.col("source_id") != F.col("session_source")),
        "fact_events: session_key không tồn tại trong fact_sessions hoặc khác nguồn",
    )
    return derived.select("event_id", "session_key")


def derive_event_keys(events: DataFrame) -> DataFrame:
    """Giữ payload trên chính dòng Silver để ML11 không phải join ngược bằng event_id."""
    if events.sparkSession.conf.get("spark.sql.session.timeZone") != TIMEZONE:
        raise ValueError("Spark session phải dùng spark.sql.session.timeZone=UTC")
    _validate(events, "fact_events", {
        "event_id": StringType, "source_id": StringType,
        "user_id": LongType, "user_session": StringType,
        "session_missing": BooleanType,
    }, ["event_id", "source_id"], "event_id")
    sid = F.regexp_replace(F.col("user_session"), SESSION_TRIM_REGEX, "")
    derived_missing = sid.isNull() | (sid == "")
    _reject(
        events,
        F.col("session_missing").isNull()
        | (F.col("session_missing") != derived_missing),
        "fact_events: session_missing không khớp user_session sau chuẩn hóa",
    )

    # array + to_json khớp công thức TV3, không ghép chuỗi thủ công.
    return events.where(~derived_missing).withColumn(
        "session_key",
        F.sha2(F.to_json(F.array(F.col("source_id"), F.col("user_id").cast("string"), sid)), 256),
    )
