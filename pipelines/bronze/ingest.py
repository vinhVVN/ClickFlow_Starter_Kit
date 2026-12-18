"""ETL06: ingest exactly one verified, registered chunk into Bronze Delta."""
import json
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import ingest, mark_failed


def main():
    a = cli_args(__doc__)
    c = load_config(a.config)
    spark = get_spark(c, "clickflow-bronze-" + a.batch_id)
    try:
        result = ingest(spark, c, a.batch_id)
        print("ETL06_RESULT " + json.dumps({**result, "spark_app_id": spark.sparkContext.applicationId}), flush=True)
    except Exception as exc:
        try:
            mark_failed(spark, c, a.batch_id, exc)
        except Exception as e:
            print("Could not record FAILED: " + str(e), flush=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
