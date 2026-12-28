"""Tổng hợp f14 từ prefix EPP; không dùng số liệu cuối phiên làm feature."""

from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, LongType, StringType, TimestampType,
)

from machine_learning.config import (
    FEATURE_COLUMNS, INTERACTION_TYPES, OBSERVATION_WINDOWS, SOURCE_ID,
    SPLIT_WINDOWS, TIMEZONE,
)

GRAIN = ["session_key", "observation_interaction_count"]


def _schema(frame, name, required):
    fields = {field.name: field.dataType for field in frame.schema.fields}
    if len(fields) != len(frame.columns):
        raise ValueError(f"{name}: tên cột bị trùng")
    for column, types in required.items():
        if column not in fields or not isinstance(fields[column], types):
            raise ValueError(f"{name}: thiếu hoặc sai kiểu cột {column}")


def _reject(frame, condition, message):
    if frame.filter(condition).limit(1).count():
        raise ValueError(message)


def _unique(frame, keys, name):
    invalid = F.lit(False)
    for key in keys:
        invalid = invalid | F.col(key).isNull()
        if isinstance(frame.schema[key].dataType, StringType):
            invalid = invalid | F.col(key).rlike(r"^\s*$")
    _reject(frame, invalid, f"{name}: khóa bị thiếu")
    _reject(frame.groupBy(*keys).count(), F.col("count") > 1, f"{name}: khóa bị trùng")


def _id(column):
    """Như notebook: cast string, ID chỉ có whitespace thành NULL."""
    value = F.col(column).cast("string")
    return F.when(~value.rlike(r"^\s*$"), value)


def _prepare_inputs(prefix, observations, popularity):
    if prefix.sparkSession.conf.get("spark.sql.session.timeZone") != TIMEZONE:
        raise ValueError("Spark session phải dùng spark.sql.session.timeZone=UTC")
    identity = {"session_key": StringType, "source_id": StringType,
                "observation_interaction_count": (IntegerType, LongType),
                "observation_time": TimestampType}
    _schema(prefix, "prefix_events", {
        **identity, "event_id": StringType, "event_time": TimestampType,
        "event_type": StringType, "product_id": (LongType, StringType),
        "category_id": (LongType, StringType), "next_observed_event_time": TimestampType,
    })
    _schema(observations, "observations", {
        **identity, "session_start": TimestampType, "split": StringType,
    })
    _schema(popularity, "popularity", {
        "source_id": StringType, "product_id": (LongType, StringType),
        "session_start_day": DateType, "popularity": DoubleType,
    })
    # view_count cuối phiên có thể đã nằm trong metadata Silver: phải thay bằng
    # view_count của prefix, tuyệt đối không dùng tổng cuối phiên làm feature.
    metadata = [column for column in observations.columns if column not in FEATURE_COLUMNS]
    if any(column.startswith("_epp_") for column in metadata):
        raise ValueError("observations chứa tên cột tạm _epp_")
    obs = observations.select(*metadata)
    _unique(obs, GRAIN, "observations")
    _unique(prefix, GRAIN + ["event_id"], "prefix_events")
    _reject(obs, F.col("source_id").isNull() | (F.col("source_id") != SOURCE_ID)
            | F.col("session_start").isNull() | F.col("observation_time").isNull()
            | (F.col("observation_time") < F.col("session_start"))
            | ~F.col("observation_interaction_count").isin(*OBSERVATION_WINDOWS)
            | F.col("split").isNull()
            | ~F.col("split").isin([name for name, _, _ in SPLIT_WINDOWS]),
            "observations: nguồn, T, split hoặc thời gian không hợp lệ")
    _reject(prefix, F.col("event_time").isNull() | F.col("event_type").isNull()
            | ~F.col("event_type").isin(*INTERACTION_TYPES)
            | F.col("observation_time").isNull() | F.col("source_id").isNull(),
            "prefix_events: thiếu trường bắt buộc hoặc chứa event ngoài tương tác")

    p = prefix.select(*identity, "event_id", "event_time", "event_type",
                      "product_id", "category_id", "next_observed_event_time")
    joined = p.join(obs.select(
        *GRAIN, F.col("source_id").alias("_epp_source"), "session_start",
        F.col("observation_time").alias("_epp_cutoff")), GRAIN, "left")
    _reject(joined, F.col("_epp_source").isNull()
            | (F.col("source_id") != F.col("_epp_source"))
            | (F.col("observation_time") != F.col("_epp_cutoff"))
            | (F.col("event_time") < F.col("session_start"))
            | (F.col("event_time") > F.col("observation_time")),
            "prefix_events: không khớp observation hoặc event ngoài prefix")
    sizes = p.groupBy(*GRAIN).agg(F.count("*").alias("_epp_count"),
                                 F.max("event_time").alias("_epp_last"))
    _reject(obs.join(sizes, GRAIN, "left"), F.col("_epp_count").isNull()
            | (F.col("_epp_count") != F.col("observation_interaction_count"))
            | (F.col("_epp_last") != F.col("observation_time")),
            "prefix_events: thiếu/thừa tương tác hoặc sai cutoff")
    times = p.select(*GRAIN, "event_time").distinct().withColumn(
        "_epp_next", F.lead("event_time").over(Window.partitionBy(*GRAIN).orderBy("event_time")))
    _reject(p.join(times, GRAIN + ["event_time"], "left"),
            ~F.col("next_observed_event_time").eqNullSafe(F.col("_epp_next")),
            "prefix_events: timestamp kế tiếp không đúng trong prefix")

    pop = popularity.select("source_id", _id("product_id").alias("product_id"),
                            "session_start_day", "popularity")
    _unique(pop, ["source_id", "product_id", "session_start_day"], "popularity")
    _reject(pop, F.col("popularity").isNull() | F.isnan("popularity")
            | (F.col("popularity") < 0) | (F.col("popularity") > 1),
            "popularity phải là số hữu hạn trong [0,1]")
    prepared = (joined.drop("_epp_source", "_epp_cutoff")
                .withColumn("product_id", _id("product_id"))
                .withColumn("category_id", _id("category_id"))
                .withColumn("session_start_day", F.to_date("session_start"))
                .join(pop, ["source_id", "product_id", "session_start_day"], "left")
                .withColumn("popularity", F.when(F.col("product_id").isNotNull(),
                                                F.coalesce(F.col("popularity"), F.lit(0.0)))))
    return prepared, obs


def build_features(
    prefix_events: DataFrame,
    observations: DataFrame,
    popularity: DataFrame,
) -> DataFrame:
    """Một dòng/phiên/T, metadata + f14 DOUBLE theo thứ tự epp_config.

    Dùng output build_prefixes/build_daily_popularity. Giữ quy tắc NULL của
    notebook, không impute, không tạo label, không train hoặc ghi Delta.
    """
    prefix, obs = _prepare_inputs(prefix_events, observations, popularity)
    # Trừ microsecond dạng integer trước khi chia để giữ độ chính xác thời gian.
    # Prefix đã kiểm tra độ dài đúng T (tối đa 8). Gom cả ba loại hành vi
    # trong một aggregate, tránh Expand cho hai COUNT DISTINCT và join lại carts.
    view = F.col("event_type") == "view"
    dwell = (F.unix_micros("next_observed_event_time")
             - F.unix_micros("event_time")) / F.lit(60_000_000.0)
    behavior = prefix.groupBy(*GRAIN).agg(
        F.count(F.when(view, 1)).alias("view_count"),
        F.size(F.collect_set(F.when(view, F.col("product_id")))).alias("unique_viewed_product_count"),
        F.max(F.when(view, F.col("popularity"))).alias("max_product_popularity"),
        F.min(F.when(view, F.col("popularity"))).alias("min_product_popularity"),
        F.avg(F.when(view, dwell)).alias("mean_observed_view_dwell_minutes"),
        F.size(F.collect_set(F.when(view, F.col("category_id")))).alias("unique_viewed_category_count"),
        F.count(F.when(F.col("event_type") == "cart", 1)).alias("cart_event_count"),
        F.count(F.when(F.col("event_type") == "remove_from_cart", 1)).alias("remove_from_cart_event_count"),
    )
    count_columns = ["view_count", "unique_viewed_product_count", "unique_viewed_category_count",
                     "cart_event_count", "remove_from_cart_event_count"]
    result = (obs.join(behavior, GRAIN, "left")
              .fillna(0, subset=count_columns)
              .withColumn("observed_duration_minutes", (F.unix_micros("observation_time")
                           - F.unix_micros("session_start")) / F.lit(60_000_000.0))
              .withColumn("view_rate_per_minute", F.when(F.col("observed_duration_minutes") > 0,
                           F.col("view_count") / F.col("observed_duration_minutes")).otherwise(0.0))
              .withColumn("session_start_hour_utc", F.hour("session_start"))
              .withColumn("session_start_day_of_week", F.pmod(F.dayofweek("session_start") + 5, F.lit(7)))
              .withColumn("is_weekend", (F.col("session_start_day_of_week") >= 5).cast("int"))
              .withColumn("session_start_day_of_year", F.dayofyear("session_start")))
    return result.select(*obs.columns, *[F.col(c).cast("double").alias(c) for c in FEATURE_COLUMNS])
