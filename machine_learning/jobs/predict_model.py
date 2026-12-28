"""ML14: load model ACTIVE EPP và tạo prediction output đúng key."""

import argparse
from pyspark.sql import functions as F

from machine_learning.model import score_epp_model
from machine_learning.registry import load_active_epp_model
from machine_learning.predict import merge_predictions_delta


def run_ml14(spark, batch_id: str, policy_version: str = "epp_v4_cosmetics_t05",
             observation_t: int = 5, target_table: str = "gold.purchase_predictions"):
    model, meta = load_active_epp_model(spark, policy_version, observation_t)
    features = spark.table("gold.purchase_features").filter(
        (F.col("policy_version") == policy_version)
        & (F.col("observation_interaction_count") == observation_t)
        & F.coalesce(F.col("is_current"), F.lit(False))
    )
    scored = score_epp_model(model, features)
    predictions = (scored
        .withColumn("model_version", F.lit(meta["model_version"]))
        .withColumn("probability", F.col("probability_positive"))
        .withColumn("prediction", (F.col("probability_positive") >= F.lit(float(meta["threshold"]))).cast("int"))
        .withColumn("scored_at", F.current_timestamp())
        .withColumn("batch_id", F.lit(batch_id))
        .select("feature_id", "session_key", "source_id", "observation_time",
                "model_version", "probability", "prediction", "scored_at", "batch_id"))
    merge_predictions_delta(spark, predictions, target_table)
    return predictions.count(), meta["model_version"]


def main() -> int:
    from common.config_loader import load_config
    from common.spark_session import get_spark
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--policy-version", default="epp_v4_cosmetics_t05")
    parser.add_argument("--observation-t", type=int, default=5)
    args = parser.parse_args()
    spark = get_spark(load_config(args.config), "clickflow-ml14-predict-epp")
    try:
        count, version = run_ml14(spark, args.batch_id, args.policy_version, args.observation_t)
        print(f"EPP_ML14_RESULT rows={count} model_version={version}", flush=True)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
