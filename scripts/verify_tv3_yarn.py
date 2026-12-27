"""Run T07–T10 on YARN, with no Hive catalog and a new private HDFS root per run."""
import re
import sys
import tempfile
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.config_loader import cli_args, load_config
from common.bronze import qualified
from pyspark.sql import SparkSession
from verify_ana05_08 import verify
from verify_ana05_08_edges import verify as verify_edges


class BeforePublish(Exception):
    """Deliberate failure of the fixture coordinator after a successful stage."""


class Fixture:
    def __init__(self, config):
        self.config = config
        self.root = "hdfs://cf-master:9000/user/clickflow/tv3-qa/" + uuid.uuid4().hex
        self.config["storage"]["root"] = self.root

    def check_isolation(self, s, fresh=False):
        if not (s.sparkContext.master == "yarn"
                and s.conf.get("spark.sql.catalogImplementation") == "in-memory"
                and s.catalog.currentCatalog() == "spark_catalog"
                and re.fullmatch(r"hdfs://cf-master:9000/user/clickflow/tv3-qa/[0-9a-f]{32}", self.root)
                and s.conf.get("spark.sql.warehouse.dir").rstrip("/") == self.root + "/warehouse"):
            raise RuntimeError("Expected a private YARN fixture with an in-memory catalog")
        if fresh:
            path = s._jvm.org.apache.hadoop.fs.Path(self.root + "/tables")
            if (path.getFileSystem(s._jsc.hadoopConfiguration()).exists(path)
                    or {db.name for db in s.catalog.listDatabases()} != {"default"}
                    or s.catalog.listTables("default")):
                raise RuntimeError("Refusing to reuse data or an existing catalog")
        else:
            detail = s.sql("DESCRIBE DETAIL gold.publish_state").first()
            expected = self.root + "/tables/gold/publish_state"
            if detail.format != "delta" or qualified(s, detail.location) != qualified(s, expected):
                raise RuntimeError("Refusing non-fixture pointer")
        print("PASS isolated HDFS root", self.root, flush=True)

    def register_batches(self, s):
        self.check_isolation(s)
        s.sql("""INSERT INTO bronze.ingestion_manifest (batch_id, source_id, record_count, status)
            SELECT e.batch_id, e.source_id, count(*), 'SILVER_READY'
            FROM silver.fact_events e LEFT ANTI JOIN bronze.ingestion_manifest m
            ON e.batch_id=m.batch_id AND e.source_id=m.source_id
            GROUP BY e.batch_id, e.source_id""").collect()

    def interrupt_before_publish(self, s, original):
        self.check_isolation(s)
        def coordinator():
            if not s.table("gold.funnel_daily").where("run_id='late_test'").take(1):
                raise AssertionError("Nothing staged")
            raise BeforePublish("injected after staging")
        try:
            coordinator()
        except BeforePublish as err:
            if s.table("gold.publish_state").select("run_id").collect() != [(original,)]:
                raise AssertionError("Premature publication") from err
            print("PASS T10 coordinator failure", err, flush=True)


def main():
    args = cli_args(__doc__)
    fixture = Fixture(load_config(args.config))
    s = (SparkSession.builder.appName("TV3-T07-T10-isolated")
         .config("spark.sql.catalogImplementation", "in-memory")
         .config("spark.sql.warehouse.dir", fixture.root + "/warehouse")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.default.parallelism", "2")
         .config("spark.databricks.delta.snapshotPartitions", "1")
         .config("spark.hadoop.fs.permissions.umask-mode", "077")
         .getOrCreate())
    try:
        s.sparkContext.setLogLevel("WARN")
        print("TV3_QA", s.sparkContext.applicationId, fixture.root, flush=True)
        with tempfile.TemporaryDirectory(prefix="tv3_qa_") as folder:
            verify(s, Path(folder), full=True, incremental=True, yarn_fixture=fixture)
            verify_edges(s)
            print("PASS TV3 YARN T07-T10 complete", flush=True)
    finally:
        s.stop()


if __name__ == "__main__":
    main()
