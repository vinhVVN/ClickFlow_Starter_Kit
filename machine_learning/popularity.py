"""Popularity theo lịch sử trước ngày bắt đầu phiên, tương đương notebook EPP."""

from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import LongType, StringType, TimestampType

from machine_learning.config import SPLIT_WINDOWS, TIMEZONE


def _validate(frame, name, schema, keys, unique_key):
    fields = {field.name: field.dataType for field in frame.schema.fields}
    if len(fields) != len(frame.columns):
        raise ValueError(f"{name}: tên cột bị trùng")
    for column, types in schema.items():
        if column not in fields or not isinstance(fields[column], types):
            raise ValueError(f"{name}: thiếu hoặc sai kiểu cột {column}")
    invalid = F.lit(False)
    for key in keys:
        invalid = invalid | F.col(key).isNull() | (F.trim(F.col(key)) == "")
    if frame.filter(invalid).limit(1).count():
        raise ValueError(f"{name}: khóa bị thiếu")
    if frame.groupBy(unique_key).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{name}: khóa {unique_key} bị trùng")


def _prior_counts(daily, needed, keys, output):
    """Bổ sung ngày tra cứu trước khi cộng dồn, không tạo tích Descartes."""
    markers = needed.select(*keys, "day").distinct().withColumn("views", F.lit(0).cast("long"))
    timeline = daily.unionByName(markers).groupBy(*keys, "day").agg(F.sum("views").alias("views"))
    window = Window.partitionBy(*keys).orderBy("day").rowsBetween(Window.unboundedPreceding, -1)
    return timeline.withColumn(output, F.coalesce(F.sum("views").over(window), F.lit(0))).select(
        *keys, "day", output)


def build_daily_popularity(
    events: DataFrame,
    sessions: DataFrame,
    event_sessions: DataFrame,
) -> DataFrame:
    """Trả source_id, product_id, session_start_day, popularity (DOUBLE).

    events chứa toàn bộ lịch sử cần tính, kể cả event không có session.
    event_sessions là mapping event_id -> session_key đã được bàn giao;
    mọi dòng mapping phải tham chiếu event/session trong đầu vào và cùng nguồn.
    product_id nhận BIGINT từ Silver hoặc STRING từ mẫu notebook; giữ kiểu đầu vào.
    View thiếu product vẫn vào mẫu số. Không tạo session, collect hoặc ghi Delta.
    Lịch sử giới hạn theo notebook: [đầu train, cuối test), UTC.
    """
    if events.sparkSession.conf.get("spark.sql.session.timeZone") != TIMEZONE:
        raise ValueError("Spark session phải dùng spark.sql.session.timeZone=UTC")
    _validate(events, "events", {
        "event_id": StringType, "source_id": StringType, "event_time": TimestampType,
        "event_type": StringType, "product_id": (LongType, StringType),
    }, ["event_id", "source_id"], "event_id")
    _validate(sessions, "sessions", {
        "session_key": StringType, "source_id": StringType, "session_start": TimestampType,
    }, ["session_key", "source_id"], "session_key")
    _validate(event_sessions, "event_sessions", {
        "event_id": StringType, "session_key": StringType,
    }, ["event_id", "session_key"], "event_id")
    if events.filter(F.col("event_time").isNull() | F.col("event_type").isNull()).limit(1).count():
        raise ValueError("events: thiếu event_time/event_type")
    if sessions.filter(F.col("session_start").isNull()).limit(1).count():
        raise ValueError("sessions: thiếu session_start")

    links = (event_sessions.select("event_id", "session_key")
             .join(events.select("event_id", F.col("source_id").alias("event_source")), "event_id", "left")
             .join(sessions.select("session_key", F.col("source_id").alias("session_source"),
                                   "session_start"), "session_key", "left"))
    if links.filter(F.col("event_source").isNull() | F.col("session_source").isNull()
                    | (F.col("event_source") != F.col("session_source"))).limit(1).count():
        raise ValueError("event_sessions: tham chiếu không tồn tại hoặc khác nguồn")

    views = view_rows(events)
    mapped_views = views.join(links.select("event_id", "session_start"), "event_id", "inner")
    return popularity_from_views(views, mapped_views)


def view_rows(events, *extra):
    """Không loại view thiếu session hoặc product khỏi mẫu số lịch sử."""
    views = events.filter(F.col("event_type") == "view").select(
        "event_id", "source_id", "event_time", "product_id", *extra)
    if isinstance(events.schema["product_id"].dataType, StringType):
        views = views.withColumn("product_id", F.when(
            ~F.col("product_id").rlike(r"^\s*$"), F.col("product_id")))

    return views


def popularity_from_views(views, mapped_views):
    """Ngày tra cứu lấy từ phiên, ngày đếm lịch sử lấy từ event."""
    needed = (mapped_views.filter(F.col("product_id").isNotNull())
              .select("source_id", "product_id", F.to_date("session_start").alias("day")).distinct())
    history = views.filter(
        (F.col("event_time") >= F.to_timestamp(F.lit(SPLIT_WINDOWS[0][1])))
        & (F.col("event_time") < F.to_timestamp(F.lit(SPLIT_WINDOWS[-1][2])))
    ).withColumn("day", F.to_date("event_time"))
    daily_products = (history.filter(F.col("product_id").isNotNull())
                      .groupBy("source_id", "product_id", "day").agg(F.count("*").alias("views")))
    daily_totals = history.groupBy("source_id", "day").agg(F.count("*").alias("views"))
    products = _prior_counts(daily_products, needed, ["source_id", "product_id"], "historical_views")
    totals = _prior_counts(daily_totals, needed, ["source_id"], "historical_total")
    return (needed.join(products, ["source_id", "product_id", "day"], "left")
            .join(totals, ["source_id", "day"], "left")
            .select("source_id", "product_id", F.col("day").alias("session_start_day"),
                    F.when(F.col("historical_total") > 0,
                           F.col("historical_views") / F.col("historical_total"))
                    .otherwise(F.lit(0.0)).cast("double").alias("popularity")))
