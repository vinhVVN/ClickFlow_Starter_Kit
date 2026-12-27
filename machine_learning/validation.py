"""Các kiểm tra nghiệm thu ML16 cho feature và prediction EPP v4."""

import math
from functools import reduce

from pyspark.sql import DataFrame, functions as F

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, SOURCE_ID


def _invalid_string(name):
    return F.col(name).isNull() | (F.trim(F.col(name)) == "")


def _reject(frame, condition, message):
    if frame.filter(condition).limit(1).count():
        raise ValueError(message)


def validate_features(features: DataFrame, observation_t: int = 5) -> dict:
    """Kiểm tra grain, schema, source, split và miền giá trị feature."""
    required = {"feature_id", "session_key", "source_id", "split",
                "observation_interaction_count", "label", *FEATURE_COLUMNS}
    missing = sorted(required.difference(features.columns))
    if missing:
        raise ValueError("features thiếu cột: " + ", ".join(missing))
    if observation_t not in OBSERVATION_WINDOWS:
        raise ValueError("T không được hỗ trợ")
    if features.filter(~F.col("source_id").eqNullSafe(F.lit(SOURCE_ID))).limit(1).count():
        raise ValueError("features chứa source ngoài Cosmetics")
    if features.filter(~F.col("observation_interaction_count").eqNullSafe(F.lit(observation_t))).limit(1).count():
        raise ValueError("features chứa T ngoài production T")
    if features.filter(_invalid_string("feature_id") | _invalid_string("session_key")).limit(1).count():
        raise ValueError("feature_id/session_key không được NULL")
    if features.groupBy("feature_id").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("feature_id bị trùng")
    if features.filter(F.col("split").isNull() | ~F.col("split").isin("train", "validation", "test")).limit(1).count():
        raise ValueError("split không hợp lệ")
    _reject(features, F.col("label").isNotNull() & ~F.col("label").isin(0, 1),
            "label phải là NULL, 0 hoặc 1")
    _reject(features, reduce(lambda a, b: a | b, [
        F.isnan(name) | (F.abs(F.col(name)) == float("inf")) for name in FEATURE_COLUMNS
    ]), "feature chứa NaN/Infinity")
    _reject(features.groupBy("session_key").agg(F.countDistinct("split").alias("n")),
            F.col("n") > 1, "session giao nhiều split")
    _reject(features.groupBy("session_key").count(), F.col("count") > 1,
            "nhiều current feature cho cùng session/policy")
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
                         model_version: str, *, threshold: float | None = None,
                         require_complete: bool = False, require_fresh: bool = False) -> dict:
    """Kiểm tra grain prediction, khóa feature, version và probability."""
    required = {"feature_id", "session_key", "model_version", "probability", "prediction"}
    missing = sorted(required.difference(predictions.columns))
    if missing:
        raise ValueError("predictions thiếu cột: " + ", ".join(missing))
    if not model_version or not model_version.strip():
        raise ValueError("model_version rỗng")
    _reject(predictions, _invalid_string("feature_id") | _invalid_string("session_key"),
            "prediction thiếu feature_id/session_key")
    if predictions.filter(~F.col("model_version").eqNullSafe(F.lit(model_version))).limit(1).count():
        raise ValueError("prediction chứa model_version khác model đang chạy")
    if predictions.groupBy("feature_id", "model_version").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("prediction bị trùng grain feature_id/model_version")
    if predictions.filter((F.col("probability") < 0) | (F.col("probability") > 1)
                          | F.isnan("probability") | F.col("probability").isNull()).limit(1).count():
        raise ValueError("probability ngoài [0,1] hoặc NULL")
    if predictions.filter(F.col("prediction").isNull() | ~F.col("prediction").isin(0, 1)).limit(1).count():
        raise ValueError("prediction phải là 0 hoặc 1")
    unknown = (predictions.select("feature_id").distinct()
               .join(features.select("feature_id").distinct(), "feature_id", "left_anti"))
    if unknown.limit(1).count():
        raise ValueError("prediction tham chiếu feature không tồn tại")
    shared = [c for c in ("session_key", "source_id", "observation_time")
              if c in predictions.columns and c in features.columns]
    linked = predictions.alias("p").join(features.alias("f"), "feature_id")
    _reject(linked, reduce(lambda a, b: a | b, [
        ~F.col("p." + c).eqNullSafe(F.col("f." + c)) for c in shared
    ]), "prediction metadata không khớp feature")
    if threshold is not None:
        if not math.isfinite(threshold) or not 0 <= threshold <= 1:
            raise ValueError("threshold ngoài [0,1]")
        _reject(predictions, F.col("prediction") != (F.col("probability") >= threshold).cast("int"),
                "prediction không khớp threshold")
    if require_complete:
        missing = features.select("feature_id").join(predictions.select("feature_id"), "feature_id", "left_anti")
        if missing.limit(1).count():
            raise ValueError("thiếu prediction cho current feature")
    if require_fresh:
        if "scored_at" not in predictions.columns or "feature_updated_at" not in features.columns:
            raise ValueError("thiếu timestamp kiểm tra freshness")
        _reject(linked, F.col("p.scored_at").isNull() | F.col("f.feature_updated_at").isNull()
                | (F.col("p.scored_at") <= F.col("f.feature_updated_at")), "prediction stale")
    return {"prediction_count": predictions.count(), "model_version": model_version}
