"""Independent read-only verification from registered Delta tables and staged chunk."""
import json
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import ingest


def main():
    a = cli_args(__doc__)
    c = load_config(a.config)
    spark = get_spark(c, "clickflow-bronze-verify")
    try:
        result = ingest(spark, c, a.batch_id, write=False)
        for table in ("bronze.events", "bronze.ingestion_manifest"):
            spark.sql("DESCRIBE DETAIL " + table).select("format", "location", "numFiles", "sizeInBytes").show(truncate=False)
        print("ETL06_VERIFY " + json.dumps({**result, "spark_app_id":spark.sparkContext.applicationId,
              "mode": c["mode"], "storage_root":c["storage"]["root"]}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
