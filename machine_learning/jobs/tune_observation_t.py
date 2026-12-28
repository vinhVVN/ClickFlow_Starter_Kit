"""Tuning T=2..8 cho EPP v4; chỉ dùng train/validation."""

import argparse
import json

from machine_learning.tuning import tune_observation_t
from machine_learning.jobs.run_features import run_epp_features


def run_tuning(spark, batch_id: str):
    result, _ = run_epp_features(spark, batch_id)
    tuning = tune_observation_t(result.features)
    output = {"selected": tuning["selected"], "trials": tuning["trials"]}
    print("EPP_TUNING_SELECTION " + json.dumps(output, sort_keys=True), flush=True)
    return output


def main() -> int:
    from common.config_loader import load_config
    from common.spark_session import get_spark

    parser = argparse.ArgumentParser(description="Tune EPP observation T")
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    config = load_config(args.config)
    spark = get_spark(config, "clickflow-epp-tuning")
    try:
        run_tuning(spark, args.batch_id)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
