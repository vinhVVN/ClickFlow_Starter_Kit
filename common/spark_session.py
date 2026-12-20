"""Shared builder; packages are provided by scripts/submit.py before JVM start."""
from pathlib import Path

def get_spark(config, app_name):
    from pyspark.sql import SparkSession
    root = config['storage']['root'].rstrip('/')
    b=(SparkSession.builder.appName(app_name)
       .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
       .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
       .config('spark.sql.session.timeZone','UTC')
       .config('spark.sql.shuffle.partitions', str(config['spark']['shuffle_partitions']))
       .config('spark.sql.warehouse.dir', root+'/warehouse')
       .config('spark.sql.adaptive.enabled','true'))
    if config['mode']=='cluster':
        c=config['catalog']
        b=(b.config('spark.hadoop.hive.metastore.uris',c['metastore_uri'])
          .config('spark.sql.hive.metastore.version',c['hive_version'])
          .config('spark.sql.hive.metastore.jars',c['hive_jars']))
    else:
        db=config['catalog']['local_db']
        Path(db).parent.mkdir(parents=True,exist_ok=True)
        b=b.config('spark.hadoop.javax.jdo.option.ConnectionURL',f'jdbc:derby:;databaseName={db};create=true')
    return b.enableHiveSupport().getOrCreate()
