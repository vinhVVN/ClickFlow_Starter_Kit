"""ETL07 preview entrypoint: one existing BRONZE_READY batch.
No persistent Silver writes until ETL08/09. Not yet an Airflow task.
"""
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.silver_clean import preview, emit

def main():
    a=cli_args(__doc__)
    c=load_config(a.config)
    spark=get_spark(c,"clickflow-etl07-"+a.batch_id[:16])
    try:
        spark.sparkContext.setLogLevel("WARN")
        report=preview(spark,c,[a.batch_id], "CLUSTER_BATCH_PREVIEW" if c["mode"]=="cluster" else "LOCAL_BATCH_PREVIEW")
        emit(report)
    finally:
        spark.stop()
if __name__=="__main__":
    main()
