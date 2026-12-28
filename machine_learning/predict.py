"""ML13-ML14: Batch inference (pyspark.ml) & MERGE idempotent vào gold.purchase_predictions."""
from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from machine_learning.train import score_probability

PREDICTION_COLUMNS = [
    "feature_id",
    "session_key",
    "source_id",
    "observation_time",
    "model_version",
    "probability",
    "prediction",
    "scored_at",
    "batch_id",
]


def _ensure_feature_id(df: DataFrame, policy_version: str = "v1") -> DataFrame:
    """Đảm bảo có cột feature_id chuẩn common.identity.feature_id nếu input chưa có sẵn."""
    if "feature_id" in df.columns:
        return df
    stamp = F.date_format(F.col("observation_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
    fid = F.sha2(F.to_json(F.array(F.col("session_key"), stamp, F.lit(policy_version))), 256)
    return df.withColumn("feature_id", fid)


def predict_batch(
    model: PipelineModel,
    features_df: DataFrame,
    model_version: str,
    threshold: float,
    batch_id: str,
    source_id: str = "multi_category",
    policy_version: str = "v1",
) -> DataFrame:
    """Chấm điểm batch từ bảng feature và trả về đúng 9 cột của gold.purchase_predictions."""
    # 1. Chỉ chấm nguồn mà model đã train (không chấm cosmetics bằng model multi_category)
    target = features_df.filter(F.col("source_id") == F.lit(source_id))

    # 2. Khi đọc từ bảng Delta (ML14), chỉ chấm các bản ghi feature hiện hành
    if "is_current" in target.columns:
        target = target.filter(F.coalesce(F.col("is_current"), F.lit(False)))

    # 3. Tuyệt đối không đưa cột label vào bước inference
    if "label" in target.columns:
        target = target.drop("label")

    target = _ensure_feature_id(target, policy_version=policy_version)

    # 4. Chạy PipelineModel (tự động chạy luôn bước tiền xử lý P3/RF đã lưu trong model)
    scored = score_probability(model, target)

    # 5. Xuất đúng 9 cột + kiểu dữ liệu của gold.purchase_predictions
    return (
        scored
        .withColumn("model_version", F.lit(model_version).cast("string"))
        .withColumn("probability", F.col("prob_pos").cast("double"))
        .withColumn("prediction", F.when(F.col("prob_pos") >= F.lit(float(threshold)), F.lit(1)).otherwise(F.lit(0)).cast("int"))
        .withColumn("scored_at", F.current_timestamp().cast("timestamp"))
        .withColumn("batch_id", F.lit(batch_id).cast("string"))
        .select(*PREDICTION_COLUMNS)
    )


def merge_predictions_delta(
    spark: SparkSession,
    predictions_df: DataFrame,
    target_table: str = "gold.purchase_predictions",
) -> None:
    """ML14: Ghi MERGE idempotent vào bảng Delta theo khóa duy nhất (feature_id, model_version)."""
    predictions_df.createOrReplaceTempView("_ml_predictions_stage")
    spark.sql(f"""
        MERGE INTO {target_table} AS t
        USING _ml_predictions_stage AS s
        ON t.feature_id = s.feature_id AND t.model_version = s.model_version
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


if __name__ == "__main__":
    raise NotImplementedError("CLI batch inference đọc/ghi Delta sẽ kích hoạt trên cluster ở ML13-ML14.")