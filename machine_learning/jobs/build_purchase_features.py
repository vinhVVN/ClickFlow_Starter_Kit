"""ML11 production entrypoint: Silver -> EPP v4 -> một T cố định -> Gold."""

import argparse
import os
import re

from machine_learning.gold_writer import merge_purchase_features, prepare_purchase_features
from machine_learning.jobs.run_features import run_epp_features


def run_ml11(spark, batch_id: str, observation_t: int = 5,
             policy_version: str | None = None,
             target_table: str = "gold.purchase_features",
             stable_full_snapshot: bool = False):
    """Chạy full snapshot đã xác minh; không dùng cho batch con."""
    if not stable_full_snapshot:
        raise RuntimeError("Cần --stable-full-snapshot sau khi cô lập writer và xác minh Silver ổn định")
    from pyspark import StorageLevel
    result, summary = run_epp_features(
        spark, batch_id, observation_windows=(observation_t,),
    )
    expected_policy = f"epp_v4_cosmetics_t{observation_t:02d}"
    if policy_version is None:
        policy_version = expected_policy
    if policy_version != expected_policy:
        raise ValueError("policy_version phải mã hóa đúng nguồn EPP và T")
    gold_features = prepare_purchase_features(
        result.features, policy_version, batch_id, observation_t=observation_t,
    ).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        feature_count = gold_features.count()
        if feature_count == 0:
            raise RuntimeError("Snapshot EPP rỗng; không ghi hoặc vô hiệu hóa feature hiện hành")
        merge_purchase_features(gold_features, policy_version, target_table)
        summary["merged_target"] = target_table
        summary["policy_version"] = policy_version
        summary["production_observation_t"] = observation_t
        summary["feature_count"] = feature_count
        return summary
    finally:
        gold_features.unpersist()


def main() -> int:
    from common.config_loader import load_config
    from common.spark_session import get_spark

    parser = argparse.ArgumentParser(description="Build and merge one production T")
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--observation-t", type=int, default=5)
    parser.add_argument("--policy-version")
    parser.add_argument("--target-table", default="gold.purchase_features")
    parser.add_argument("--stable-full-snapshot", action="store_true",
                        help="Xác nhận thủ công snapshot Silver đầy đủ và không có writer đồng thời")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", args.batch_id):
        parser.error("invalid batch-id")
    # scripts/submit.py forwards the environment but not arbitrary job options.
    stable_full_snapshot = (args.stable_full_snapshot or
                            os.environ.get("CLICKFLOW_EPP_STABLE_FULL_SNAPSHOT") == "1")
    if not stable_full_snapshot:
        parser.error("Cần --stable-full-snapshot sau khi xác minh Silver ổn định và writer đã dừng")
    config = load_config(args.config)
    spark = get_spark(config, "clickflow-ml11-purchase-features")
    try:
        run_ml11(spark, args.batch_id, args.observation_t,
                 args.policy_version, args.target_table, stable_full_snapshot)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
