"""ML11 production entrypoint: Silver -> EPP v4 -> một T cố định -> Gold."""

import argparse
import re

from machine_learning.gold_writer import merge_purchase_features, prepare_purchase_features
from machine_learning.jobs.run_features import run_epp_features


def run_ml11(spark, batch_id: str, observation_t: int = 5,
             policy_version: str | None = None,
             target_table: str = "gold.purchase_features"):
    """Chạy feature build, khóa một T và MERGE vào Gold."""
    result, summary = run_epp_features(spark, batch_id)
    if policy_version is None:
        policy_version = f"epp_v4_cosmetics_t{observation_t:02d}"
    gold_features = prepare_purchase_features(
        result.features, policy_version, batch_id, observation_t=observation_t)
    merge_purchase_features(gold_features, target_table)
    summary["merged_target"] = target_table
    summary["policy_version"] = policy_version
    summary["production_observation_t"] = observation_t
    summary["feature_count"] = gold_features.count()
    return summary


def main() -> int:
    from common.config_loader import load_config
    from common.spark_session import get_spark

    parser = argparse.ArgumentParser(description="Build and merge one production T")
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--observation-t", type=int, default=5)
    parser.add_argument("--policy-version")
    parser.add_argument("--target-table", default="gold.purchase_features")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", args.batch_id):
        parser.error("invalid batch-id")
    config = load_config(args.config)
    spark = get_spark(config, "clickflow-ml11-purchase-features")
    try:
        run_ml11(spark, args.batch_id, args.observation_t,
                 args.policy_version, args.target_table)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
