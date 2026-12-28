"""Refresh incremental Silver and stage six business tables for TV2. Single writer only."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from pipelines.gold.build_gold_analytics import run_ana12
from pipelines.sessions.analytics_runtime import validate_config


def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    validate_config(config)
    spark = get_spark(config, "clickflow-ana12")
    try:
        print(run_ana12(spark, args.batch_id, config=config), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
