"""End-to-end cluster smoke test cho trọn chuỗi ML11 -> ML12/13 -> ML14.

Chỉ ghi vào namespace tạm `ml_smoke_tmp` dưới `<root>/_smoke/ml_e2e/<batch_id>/`.
KHÔNG đụng vào bất kỳ bảng Gold thật hay model production nào.
Mục đích: kiểm chứng trong ~1-2 phút toàn bộ Spark YARN + Hive Metastore +
Delta Spark SQL MERGE (ML11, ML12, ML13, ML14) + lưu/load model HDFS.
"""

from __future__ import annotations

import json
import socket
from datetime import datetime, timezone

from pyspark.sql import functions as F

from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from machine_learning.config import FEATURE_COLUMNS, SOURCE_ID
from machine_learning.gold_writer import merge_purchase_features, prepare_purchase_features
from machine_learning.model import (
    build_evaluation_record,
    choose_threshold,
    evaluate_constant_baseline,
    evaluate_epp_model,
    score_epp_model,
    train_epp_model,
    validate_training_splits,
    write_ml_evaluation,
)
from machine_learning.predict import merge_predictions_delta
from machine_learning.registry import (
    build_epp_registry_record,
    load_active_epp_model,
    make_epp_model_version,
    register_epp_model,
    save_epp_model,
)

POLICY_VERSION = "epp_v4_cosmetics_t05"
OBSERVATION_T = 5


def _build_smoke_features(spark):
    schema = ", ".join([
        "session_key string", "source_id string", "session_start timestamp",
        "session_end timestamp", "observation_time timestamp",
        "observation_interaction_count int", "split string", "label int",
        "label_exclusion_reason string",
    ] + [f"{col} double" for col in FEATURE_COLUMNS])

    rows = []
    split_times = {
        "train": datetime(2019, 10, 15, 10, 0, tzinfo=timezone.utc),
        "validation": datetime(2020, 1, 15, 10, 0, tzinfo=timezone.utc),
        "test": datetime(2020, 2, 15, 10, 0, tzinfo=timezone.utc),
    }
    for split, ts in split_times.items():
        for idx, label in enumerate((0, 0, 1, 1)):
            vec = [float(label + 1 + (i % 3)) for i in range(len(FEATURE_COLUMNS))]
            rows.append((
                f"smoke_{split}_{idx}", SOURCE_ID, ts, ts, ts,
                OBSERVATION_T, split, label, None, *vec,
            ))
    return spark.createDataFrame(rows, schema)


def run_smoke_e2e(spark, batch_id: str, storage_root: str) -> dict:
    base_uri = f"{storage_root.rstrip('/')}/_smoke/ml_e2e/{batch_id}"
    spark.sql("CREATE DATABASE IF NOT EXISTS ml_smoke_tmp")

    feat_tbl = f"ml_smoke_tmp.purchase_features_{batch_id}"
    reg_tbl = f"ml_smoke_tmp.model_registry_{batch_id}"
    eval_tbl = f"ml_smoke_tmp.ml_evaluation_{batch_id}"
    pred_tbl = f"ml_smoke_tmp.purchase_predictions_{batch_id}"

    # 1. ML11: prepare + Delta Spark SQL MERGE (including WHEN NOT MATCHED BY SOURCE) + rerun
    raw = _build_smoke_features(spark)
    gold_features = prepare_purchase_features(raw, POLICY_VERSION, batch_id, OBSERVATION_T)
    gold_features.limit(0).write.format("delta").option("path", f"{base_uri}/purchase_features").saveAsTable(feat_tbl)
    merge_purchase_features(gold_features, POLICY_VERSION, target_table=feat_tbl)
    merge_purchase_features(gold_features, POLICY_VERSION, target_table=feat_tbl)
    feat_count = spark.table(feat_tbl).filter("is_current = true").count()
    if feat_count != 12:
        raise RuntimeError(f"ML11 smoke count sai sau rerun: {feat_count} != 12")

    # 2. ML12 + ML13: validate splits + train + baseline + save HDFS + register + write ml_evaluation
    features = spark.table(feat_tbl).filter(
        (F.col("policy_version") == POLICY_VERSION)
        & (F.col("observation_interaction_count") == OBSERVATION_T)
        & F.coalesce(F.col("is_current"), F.lit(False))
    )
    split_counts = validate_training_splits(features, OBSERVATION_T)
    train_prevalence = split_counts["train"][1] / (split_counts["train"][0] + split_counts["train"][1])
    model, train_sec = train_epp_model(features, OBSERVATION_T, num_trees=5, max_depth=3)
    val_scored = score_epp_model(model, features.filter("split = 'validation' AND label IS NOT NULL"))
    threshold, _ = choose_threshold(val_scored)
    val_m = evaluate_epp_model(model, features, "validation", threshold)
    test_m = evaluate_epp_model(model, features, "test", threshold)
    base_val = evaluate_constant_baseline(split_counts, "validation", train_prevalence, threshold)
    base_test = evaluate_constant_baseline(split_counts, "test", train_prevalence, threshold)

    model_version = make_epp_model_version(POLICY_VERSION, batch_id)
    baseline_version = f"constant_baseline_{POLICY_VERSION}_{batch_id}"
    model_uri = save_epp_model(model, f"{base_uri}/models", model_version)
    reg_record = build_epp_registry_record(
        model_version, model_uri, POLICY_VERSION, OBSERVATION_T, threshold, batch_id, status="ACTIVE",
    )
    spark.createDataFrame([reg_record]).limit(0).write.format("delta") \
        .option("path", f"{base_uri}/model_registry").saveAsTable(reg_tbl)
    register_epp_model(spark, reg_record, registry_table=reg_tbl, activate=True)

    eval_records = [
        build_evaluation_record(model_version, val_m, train_sec),
        build_evaluation_record(model_version, test_m, train_sec),
        build_evaluation_record(baseline_version, base_val, 0.0),
        build_evaluation_record(baseline_version, base_test, 0.0),
    ]
    from machine_learning.model import EVALUATION_COLUMNS, EVALUATION_SCHEMA
    spark.createDataFrame(eval_records, schema=EVALUATION_SCHEMA).select(*EVALUATION_COLUMNS) \
        .limit(0).write.format("delta").option("path", f"{base_uri}/ml_evaluation").saveAsTable(eval_tbl)
    write_ml_evaluation(spark, eval_records, evaluation_table=eval_tbl)
    eval_count = spark.table(eval_tbl).count()
    if eval_count != 4:
        raise RuntimeError(f"ML13 smoke eval count sai: {eval_count} != 4")

    # 3. ML14: load ACTIVE model from HDFS + score + Delta MERGE + rerun idempotency
    loaded_model, meta = load_active_epp_model(spark, POLICY_VERSION, OBSERVATION_T, registry_table=reg_tbl)
    scored = score_epp_model(loaded_model, features)
    predictions = (
        scored
        .withColumn("model_version", F.lit(meta["model_version"]))
        .withColumn("probability", F.col("probability_positive"))
        .withColumn("prediction", (F.col("probability_positive") >= F.lit(float(meta["threshold"]))).cast("int"))
        .withColumn("scored_at", F.current_timestamp())
        .withColumn("batch_id", F.lit(batch_id))
        .select("feature_id", "session_key", "source_id", "observation_time",
                "model_version", "probability", "prediction", "scored_at", "batch_id")
    )
    predictions.limit(0).write.format("delta") \
        .option("path", f"{base_uri}/purchase_predictions").saveAsTable(pred_tbl)
    merge_predictions_delta(spark, predictions, target_table=pred_tbl)
    merge_predictions_delta(spark, predictions, target_table=pred_tbl)
    pred_count = spark.table(pred_tbl).count()
    if pred_count != 12:
        raise RuntimeError(f"ML14 smoke pred count sai sau rerun: {pred_count} != 12")

    executor_hosts = sorted(
        spark.sparkContext.parallelize(range(12), 6)
        .mapPartitions(lambda _: [socket.gethostname()])
        .distinct()
        .collect()
    )
    summary = {
        "batch_id": batch_id,
        "executor_hosts": executor_hosts,
        "features_count": feat_count,
        "registry_active": spark.table(reg_tbl).filter("status = 'ACTIVE'").count(),
        "evaluation_count": eval_count,
        "predictions_count": pred_count,
        "model_uri": model_uri,
        "smoke_db": "ml_smoke_tmp",
    }
    print("ML_E2E_SMOKE_PASS " + json.dumps(summary, sort_keys=True), flush=True)
    return summary


def main() -> int:
    args = cli_args("End-to-end cluster smoke test ML11->ML12/13->ML14 in ml_smoke_tmp")
    config = load_config(args.config)
    config["spark"]["shuffle_partitions"] = 6
    spark = get_spark(config, "clickflow-ml-e2e-smoke")
    try:
        spark.sparkContext.setLogLevel("WARN")
        print("APPLICATION ID", spark.sparkContext.applicationId, flush=True)
        run_smoke_e2e(spark, args.batch_id, config["storage"]["root"])
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
