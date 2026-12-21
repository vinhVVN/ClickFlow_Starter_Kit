"""Small, non-destructive Delta smoke. Requires Spark + packages; not a production job."""
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark

def main():
    a=cli_args(); c=load_config(a.config); spark=get_spark(c,'clickflow-smoke-'+a.batch_id)
    path=c['storage']['root'].rstrip('/')+'/_smoke/'+a.batch_id
    try:
        spark.createDataFrame([(1,'before'),(2,'keep')],['id','state']).write.format('delta').mode('errorifexists').save(path)
        update=spark.createDataFrame([(1,'after'),(3,'new')],['id','state'])
        update.createOrReplaceTempView('smoke_updates')
        spark.sql(f"MERGE INTO delta.`{path}` t USING smoke_updates s ON t.id=s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
        assert spark.read.format('delta').load(path).count()==3
        assert spark.read.format('delta').option('versionAsOf',0).load(path).count()==2
        assert spark.read.format('delta').load(path).where("id=1 AND state='after'").count()==1
        print('SMOKE PASS: Delta create, MERGE, version 0; path=',path)
        if c['mode']=='cluster':
            import socket
            hosts=(spark.sparkContext.parallelize(range(48),48).mapPartitions(lambda it: [socket.gethostname()] if next(iter(it),None) is not None else []).distinct().collect())
            print('Observed task hosts (verify Spark UI too):',hosts)
    finally: spark.stop()
if __name__=='__main__': main()
