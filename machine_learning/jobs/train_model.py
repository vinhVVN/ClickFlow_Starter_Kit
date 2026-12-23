"""ML13: train, evaluate và đăng ký RandomForest EPP v4."""

import argparse
import json

from machine_learning.model import (choose_threshold, evaluate_epp_model, score_epp_model,
                                    train_epp_model, validate_training_splits)
from machine_learning.registry import (
    build_epp_registry_record, make_epp_model_version, register_epp_model, save_epp_model,
)


def run_ml13(spark, batch_id: str, policy_version: str = "epp_v4_cosmetics_t05",
             observation_t: int = 5, activate: bool = True):
    from pyspark.sql import functions as F
    features = spark.table("gold.purchase_features").filter(
        (F.col("policy_version") == policy_version)
        & (F.col("observation_interaction_count") == observation_t)
        & F.coalesce(F.col("is_current"), F.lit(False))
    )
    split_counts = validate_training_splits(features, observation_t)
    print("EPP_TRAIN_SPLIT_COUNTS " + json.dumps(split_counts, sort_keys=True), flush=True)
    model, training_seconds = train_epp_model(features, observation_t)
    validation_scored = score_epp_model(model, features.filter("split = 'validation' AND label IS NOT NULL"))
    threshold, threshold_metrics = choose_threshold(validation_scored)
    validation = evaluate_epp_model(model, features, "validation", threshold)
    test = evaluate_epp_model(model, features, "test", threshold)
    model_version = make_epp_model_version(policy_version, batch_id)
    root = spark.conf.get("spark.sql.warehouse.dir").rstrip("/") + "/../models"
    model_uri = save_epp_model(model, root, model_version)
    record = build_epp_registry_record(model_version, model_uri, policy_version,
                                       observation_t, threshold, batch_id,
                                       status="ACTIVE" if activate else "CANDIDATE")
    register_epp_model(spark, record, activate=activate)
    output = {"model_version": model_version, "model_uri": model_uri,
              "training_seconds": training_seconds, "threshold": threshold_metrics,
              "validation": validation, "test": test}
    print("EPP_ML13_RESULT " + json.dumps(output, default=str, sort_keys=True), flush=True)
    return output


def main() -> int:
    from common.config_loader import load_config
    from common.spark_session import get_spark
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--policy-version", default="epp_v4_cosmetics_t05")
    parser.add_argument("--observation-t", type=int, default=5)
    args = parser.parse_args()
    spark = get_spark(load_config(args.config), "clickflow-ml13-train-epp")
    try:
        run_ml13(spark, args.batch_id, args.policy_version, args.observation_t)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
