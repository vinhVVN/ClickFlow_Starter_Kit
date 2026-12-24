"""ML13: train, evaluate và đăng ký RandomForest EPP v4."""

import argparse
import json

from machine_learning.model import (
    build_evaluation_record, choose_threshold, evaluate_constant_baseline,
    evaluate_epp_model, score_epp_model, train_epp_model,
    validate_training_splits, write_ml_evaluation,
)
from machine_learning.registry import (
    build_epp_registry_record, make_epp_model_version, register_epp_model, save_epp_model,
)


def run_ml13(spark, batch_id: str, policy_version: str = "epp_v4_cosmetics_t05",
             observation_t: int = 5, activate: bool = True,
             evaluation_table: str = "gold.ml_evaluation"):
    from pyspark.sql import functions as F
    features = spark.table("gold.purchase_features").filter(
        (F.col("policy_version") == policy_version)
        & (F.col("observation_interaction_count") == observation_t)
        & F.coalesce(F.col("is_current"), F.lit(False))
    )
    split_counts = validate_training_splits(features, observation_t)
    print("EPP_TRAIN_SPLIT_COUNTS " + json.dumps(split_counts, sort_keys=True), flush=True)
    train_total = split_counts["train"][0] + split_counts["train"][1]
    train_prevalence = split_counts["train"][1] / train_total
    model, training_seconds = train_epp_model(features, observation_t)
    validation_scored = score_epp_model(model, features.filter("split = 'validation' AND label IS NOT NULL"))
    threshold, threshold_metrics = choose_threshold(validation_scored)
    validation = evaluate_epp_model(model, features, "validation", threshold)
    test = evaluate_epp_model(model, features, "test", threshold)
    baseline_validation = evaluate_constant_baseline(split_counts, "validation", train_prevalence, threshold)
    baseline_test = evaluate_constant_baseline(split_counts, "test", train_prevalence, threshold)
    model_version = make_epp_model_version(policy_version, batch_id)
    baseline_version = f"constant_baseline_{policy_version}_{batch_id}"
    root = spark.conf.get("spark.sql.warehouse.dir").rstrip("/") + "/../models"
    model_uri = save_epp_model(model, root, model_version)
    record = build_epp_registry_record(model_version, model_uri, policy_version,
                                       observation_t, threshold, batch_id,
                                       status="ACTIVE" if activate else "CANDIDATE")
    register_epp_model(spark, record, activate=activate)
    eval_records = [
        build_evaluation_record(model_version, validation, training_seconds),
        build_evaluation_record(model_version, test, training_seconds),
        build_evaluation_record(baseline_version, baseline_validation, 0.0),
        build_evaluation_record(baseline_version, baseline_test, 0.0),
    ]
    write_ml_evaluation(spark, eval_records, evaluation_table=evaluation_table)
    output = {
        "model_version": model_version,
        "baseline_version": baseline_version,
        "model_uri": model_uri,
        "train_prevalence": train_prevalence,
        "training_seconds": training_seconds,
        "threshold": threshold_metrics,
        "validation": validation,
        "test": test,
        "baseline_validation": baseline_validation,
        "baseline_test": baseline_test,
    }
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
