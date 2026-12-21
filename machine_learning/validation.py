"""Các kiểm tra nghiệm thu ML16 cho feature và prediction EPP v4."""

from pyspark.sql import DataFrame, functions as F

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, SOURCE_ID


def validate_features(features: DataFrame, observation_t: int = 5) -> dict:
    """Kiểm tra grain, schema, source, split và miền giá trị feature."""
    required = {"feature_id", "session_key", "source_id", "split",
                "observation_interaction_count", "label", *FEATURE_COLUMNS}
    missing = sorted(required.difference(features.columns))
    if missing:
        raise ValueError("features thiếu cột: " + ", ".join(missing))
    if features.filter(F.col("source_id") != SOURCE_ID).limit(1).count():
        raise ValueError("features chứa source ngoài Cosmetics")
    if features.filter(F.col("observation_interaction_count") != observation_t).limit(1).count():
        raise ValueError("features chứa T ngoài production T")
    if features.filter(F.col("feature_id").isNull() | F.col("session_key").isNull()).limit(1).count():
        raise ValueError("feature_id/session_key không được NULL")
    if features.groupBy("feature_id").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("feature_id bị trùng")
    if features.filter(~F.col("split").isin("train", "validation", "test")).limit(1).count():
        raise ValueError("split không hợp lệ")
    return {
        "row_count": features.count(),
        "feature_count": len(FEATURE_COLUMNS),
        "observation_t": observation_t,
        "label_null_count": features.filter(F.col("label").isNull()).count(),
    }


def validate_no_purchase_leakage(features: DataFrame, events: DataFrame,
                                 event_sessions: DataFrame) -> None:
    """Fail nếu purchase cùng session xảy ra trước hoặc tại observation_time."""
    purchases = (event_sessions.join(
        events.select("event_id", "event_type", "event_time"), "event_id", "inner")
        .filter(F.col("event_type") == "purchase")
        .select("session_key", F.col("event_time").alias("purchase_time")))
    invalid = (features.select("session_key", "observation_time")
               .join(purchases, "session_key", "inner")
               .filter(F.col("purchase_time") <= F.col("observation_time")))
    if invalid.limit(1).count():
        raise ValueError("Phát hiện purchase trước/tại cutoff: leakage")


def validate_predictions(predictions: DataFrame, features: DataFrame,
                         model_version: str) -> dict:
    """Kiểm tra grain prediction, khóa feature, version và probability."""
    required = {"feature_id", "session_key", "model_version", "probability", "prediction"}
    missing = sorted(required.difference(predictions.columns))
    if missing:
        raise ValueError("predictions thiếu cột: " + ", ".join(missing))
    if predictions.filter(F.col("model_version") != model_version).limit(1).count():
        raise ValueError("prediction chứa model_version khác model đang chạy")
    if predictions.groupBy("feature_id", "model_version").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("prediction bị trùng grain feature_id/model_version")
    if predictions.filter((F.col("probability") < 0) | (F.col("probability") > 1)
                          | F.col("probability").isNull()).limit(1).count():
        raise ValueError("probability ngoài [0,1] hoặc NULL")
    if predictions.filter(~F.col("prediction").isin(0, 1)).limit(1).count():
        raise ValueError("prediction phải là 0 hoặc 1")
    unknown = (predictions.select("feature_id").distinct()
               .join(features.select("feature_id").distinct(), "feature_id", "left_anti"))
    if unknown.limit(1).count():
        raise ValueError("prediction tham chiếu feature không tồn tại")
    return {"prediction_count": predictions.count(), "model_version": model_version}
