"""ETL06: validate and register one immutable staging descriptor."""
import json
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import register


def main():
    a = cli_args(__doc__)
    c = load_config(a.config)
    spark = get_spark(c, "clickflow-register-" + a.batch_id)
    try:
        result = register(spark, c, a.batch_id)
        print("ETL06_REGISTER " + json.dumps({**result, "spark_app_id": spark.sparkContext.applicationId}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
