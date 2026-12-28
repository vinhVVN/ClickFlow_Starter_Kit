"""ML11 production entrypoint: Silver -> EPP v4 -> một T cố định -> Gold."""

import argparse
from contextlib import ExitStack
import json
import os
import re

from machine_learning.gold_writer import merge_purchase_features, prepare_purchase_features
from machine_learning.jobs.run_features import load_silver
from machine_learning.ml11_snapshot import ml11_snapshot, ml11_stage


def run_ml11(spark, batch_id: str, observation_t: int = 5,
             policy_version: str | None = None,
             target_table: str = "gold.purchase_features",
             stable_full_snapshot: bool = False):
    """Chạy full snapshot đã xác minh; không dùng cho batch con."""
    if not stable_full_snapshot:
        raise RuntimeError("Cần --stable-full-snapshot sau khi cô lập writer và xác minh Silver ổn định")
    from pyspark import StorageLevel
    expected_policy = f"epp_v4_cosmetics_t{observation_t:02d}"
    if policy_version is None:
        policy_version = expected_policy
    if policy_version != expected_policy:
        raise ValueError("policy_version phải mã hóa đúng nguồn EPP và T")
    events, sessions, progress = load_silver(spark, batch_id)
    with ExitStack() as cleanup:
        with ml11_snapshot(events, sessions, progress, observation_t) as (features, summary):
            with ml11_stage("gold_prepare") as metrics:
                gold_features = prepare_purchase_features(
                    features, policy_version, batch_id, observation_t=observation_t,
                ).persist(StorageLevel.DISK_ONLY)
                cleanup.callback(gold_features.unpersist, blocking=True)
                feature_count = gold_features.count()
                if feature_count == 0:
                    raise RuntimeError("Snapshot EPP rỗng; không ghi hoặc vô hiệu hóa feature hiện hành")
                if feature_count != summary["feature_count"]:
                    raise RuntimeError("Số dòng Gold không khớp feature đã kiểm tra")
                metrics["rows"] = feature_count
            summary["batch_id"] = batch_id
            print("EPP_ML11_FEATURE_BUILD " + json.dumps(summary, sort_keys=True), flush=True)
        with ml11_stage("merge") as metrics:
            merge_purchase_features(gold_features, policy_version, target_table)
            metrics["rows"] = feature_count
        summary.update(merged_target=target_table, policy_version=policy_version,
                       production_observation_t=observation_t)
        print("EPP_ML11_MERGED " + json.dumps(summary, sort_keys=True), flush=True)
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
