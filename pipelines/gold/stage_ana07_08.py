"""Stage only funnel and abandonment locally. Never publish."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from pipelines.gold.build_gold_analytics import stage_ana07_08


def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    if config["mode"] != "local" or config["analytics"]["strict_order"] is not True:
        raise ValueError("Local strict order required")
    spark = get_spark(config, "clickflow-ana07-08")
    try:
        print(stage_ana07_08(spark, args.batch_id))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
