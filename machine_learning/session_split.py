"""Gán tập ở cấp phiên đã được bàn giao; không chia lại session hay ghi Delta."""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import BooleanType, StringType, TimestampType

from machine_learning.config import (
    LABEL_CLOSURE_MINUTES, SOURCE_ID, SPLIT_WINDOWS, TIMEZONE,
)


def _validate(frame, name, required, key):
    """Fail rõ khi schema/key sai; chỉ đưa kết quả count nhỏ về driver."""
    fields = {field.name: field.dataType for field in frame.schema.fields}
    if len(fields) != len(frame.columns):
        raise ValueError(f"{name}: tên cột bị trùng")
    for column, dtype in required.items():
        if column not in fields or not isinstance(fields[column], dtype):
            raise ValueError(f"{name}: cột {column} phải có kiểu {dtype.__name__}")
    invalid_key = F.col(key).isNull() | (F.trim(F.col(key)) == "")
    invalid_source = F.col("source_id").isNull() | (F.trim(F.col("source_id")) == "")
    if frame.filter(invalid_key | invalid_source).limit(1).count():
        raise ValueError(f"{name}: khóa {key}/source_id bị thiếu")
    if frame.groupBy(key).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{name}: khóa {key} bị trùng")


def assign_session_split(sessions: DataFrame, progress: DataFrame) -> DataFrame:
    """Giữ các phiên và thêm label_available_time, split, split_exclusion_reason.

    Yêu cầu timestamp và Spark session UTC. Kiểm tra khóa bằng Spark actions
    trước khi join để không âm thầm nhân dòng. Phiên không đủ điều kiện vẫn
    được giữ với split=NULL; hàm không tạo nhãn 0/1 và không ghi dữ liệu.
    """
    if sessions.sparkSession.conf.get("spark.sql.session.timeZone") != TIMEZONE:
        raise ValueError("Spark session phải dùng spark.sql.session.timeZone=UTC")
    _validate(sessions, "sessions", {
        "session_key": StringType, "source_id": StringType,
        "session_start": TimestampType, "session_end": TimestampType,
        "is_finalized": BooleanType, "is_censored": BooleanType,
    }, "session_key")
    _validate(progress, "progress", {
        "source_id": StringType, "coverage_start": TimestampType,
        "complete_through": TimestampType,
    }, "source_id")
    reserved = {"label_available_time", "split", "split_exclusion_reason",
                "_epp_coverage_start", "_epp_complete_through"}
    if reserved.intersection(sessions.columns):
        raise ValueError("sessions đã chứa cột đầu ra hoặc cột tạm của epp_split")

    interval = F.expr(f"INTERVAL {LABEL_CLOSURE_MINUTES} MINUTES")
    joined = sessions.join(progress.select(
        "source_id", F.col("coverage_start").alias("_epp_coverage_start"),
        F.col("complete_through").alias("_epp_complete_through"),
    ), "source_id", "left").withColumn(
        "label_available_time", F.col("session_end") + interval)

    candidate = F.lit(None).cast("string")
    for name, start, end in reversed(SPLIT_WINDOWS):
        candidate = F.when(
            (F.col("session_start") >= F.to_timestamp(F.lit(start)))
            & (F.col("label_available_time") < F.to_timestamp(F.lit(end))),
            F.lit(name),
        ).otherwise(candidate)

    reason = (
        F.when(F.col("source_id") != SOURCE_ID, "unsupported_source")
        .when(F.col("session_start").isNull() | F.col("session_end").isNull()
              | (F.col("session_end") < F.col("session_start")), "invalid_session_time")
        .when(F.col("_epp_coverage_start").isNull() | F.col("_epp_complete_through").isNull(),
              "missing_coverage")
        .when((F.col("_epp_complete_through") <= F.col("_epp_coverage_start"))
              | (F.col("session_start") < F.col("_epp_coverage_start") + interval)
              | (F.col("label_available_time") > F.col("_epp_complete_through")),
              "insufficient_coverage")
        .when(~F.coalesce(F.col("is_finalized"), F.lit(False))
              | F.coalesce(F.col("is_censored"), F.lit(True)), "not_finalized_or_censored")
        .when(candidate.isNull(), "outside_period_or_cross_boundary")
        .otherwise(F.lit(None).cast("string"))
    )
    return (joined.withColumn("split_exclusion_reason", reason)
            .withColumn("split", F.when(F.col("split_exclusion_reason").isNull(), candidate)
                        .otherwise(F.lit(None).cast("string")))
            .select(*sessions.columns, "label_available_time", "split", "split_exclusion_reason"))
