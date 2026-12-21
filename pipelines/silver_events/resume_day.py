import json
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import require
from run_day import load_day, run_silver

args = cli_args("Resume historical day from Bronze")
config = load_config(args.config)

spark = get_spark(config, "clickflow-resume-silver")

try:
    spark.sparkContext.setLogLevel("WARN")
    require(config["mode"] == "cluster", "Cluster required")

    stage, bids = load_day(spark, config, args.batch_id)

    print("DAY_RESUME_START", flush=True)

    result = run_silver(spark, config, bids, args.batch_id)

    require(
        result["input"] == stage["selected_records"],
        "Day count mismatch"
    )

    print("DAY_RESUME_RESULT " + json.dumps(result), flush=True)
    print("DAY_RESUME_PASS", flush=True)
finally:
    spark.stop()
