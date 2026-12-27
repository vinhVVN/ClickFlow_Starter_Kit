"""Delta retry/freshness with the exact production view in a unique fixture namespace.

Local run requires the pinned Delta JARs. YARN uses run_ml16_fixtures.py.
Never drops data, resets checkpoints, or writes production tables.
"""
from datetime import datetime, timezone
from pathlib import Path
import re
import tempfile
import unittest
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

from machine_learning.acceptance import assert_same_rows
from machine_learning.config import FEATURE_COLUMNS
from machine_learning.gold_writer import merge_purchase_features, prepare_purchase_features
from machine_learning.predict import merge_predictions_delta
from machine_learning.jobs.verify_ml16 import table_snapshot, read_snapshot


class ML16DeltaAcceptanceTests(unittest.TestCase):
    fixture_root = None  # Explicitly supplied _smoke root on YARN.

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()
        cls.owns_session = cls.spark is None
        if cls.owns_session:
            cls.temp = tempfile.TemporaryDirectory(prefix="ml16_delta_")
            cls.fixture_root = Path(cls.temp.name).as_uri()
            cls.spark = (SparkSession.builder.master("local[2]").appName("ml16-delta-fixture")
                         .config("spark.sql.catalogImplementation", "in-memory")
                         .config("spark.sql.warehouse.dir", cls.fixture_root + "/warehouse")
                         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                         .config("spark.sql.session.timeZone", "UTC")
                         .config("spark.sql.shuffle.partitions", "2")
                         .config("spark.databricks.delta.snapshotPartitions", "2")
                         .config("spark.ui.enabled", "false").getOrCreate())
        if not cls.fixture_root:
            raise ValueError("YARN fixture yêu cầu root riêng trong _smoke")
        cls.namespace = "ml16_fixture_" + uuid4().hex
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.spark.sql(f"CREATE DATABASE {cls.namespace} LOCATION '{cls.fixture_root}/{cls.namespace}'")

    @classmethod
    def tearDownClass(cls):
        if cls.owns_session:
            cls.spark.stop()
            cls.temp.cleanup()

    def test_delta_retry_active_current_and_fresh_view(self):
        spark, ns = self.spark, self.namespace
        policy = "epp_v4_cosmetics_t05"
        start = datetime(2019, 10, 10, 10, tzinfo=timezone.utc)
        schema = ("session_key string, source_id string, session_start timestamp, session_end timestamp, "
                  "observation_time timestamp, observation_interaction_count int, split string, label int, "
                  "label_exclusion_reason string, " + ", ".join(c + " double" for c in FEATURE_COLUMNS))
        raw = spark.createDataFrame([("s1", "cosmetics", start, start, start, 5, "train", 1, None)
                                     + tuple(1. for _ in FEATURE_COLUMNS)], schema)
        features = prepare_purchase_features(raw, policy, "fixture", 5).withColumn(
            "feature_updated_at", F.to_timestamp(F.lit("2026-01-01")))
        features.limit(0).write.format("delta").saveAsTable(ns + ".purchase_features")
        merge_purchase_features(features, policy, ns + ".purchase_features")
        registry = spark.createDataFrame([("rf", "cosmetics", policy, "ACTIVE"),
                                          ("retired", "cosmetics", policy, "RETIRED")],
                                         "model_version string, source_id string, policy_version string, status string")
        registry.write.format("delta").saveAsTable(ns + ".model_registry")

        def score(frame, stamp, model="rf"):
            return (frame.select("feature_id", "session_key", "source_id", "observation_time")
                    .withColumn("model_version", F.lit(model)).withColumn("probability", F.lit(.7))
                    .withColumn("prediction", F.lit(1)).withColumn("scored_at", F.to_timestamp(F.lit(stamp)))
                    .withColumn("batch_id", F.lit("same_fixture_batch")))
        first = score(features, "2026-01-02")
        first.limit(0).write.format("delta").saveAsTable(ns + ".purchase_predictions")
        merge_predictions_delta(spark, first, ns + ".purchase_predictions")
        before_meta = table_snapshot(spark, ns + ".purchase_predictions")
        merge_predictions_delta(spark, score(features, "2026-01-03"), ns + ".purchase_predictions")
        after_meta = table_snapshot(spark, ns + ".purchase_predictions")
        self.assertGreater(after_meta['version'], before_meta['version'])
        self.assertEqual(after_meta['id'], before_meta['id'])
        before = read_snapshot(spark, before_meta)
        after = spark.table(ns + ".purchase_predictions")
        assert_same_rows(before, after, [c for c in after.columns if c != "scored_at"], "Retry changed predictions")
        self.assertEqual(after.count(), 1)
        ddl = (Path(__file__).resolve().parents[2] / "contracts/create_tables.sql").read_text()
        select = re.search(r"CREATE VIEW IF NOT EXISTS gold.v_purchase_predictions AS (.*?);", ddl, re.S).group(1)
        spark.sql(f"CREATE VIEW {ns}.v_purchase_predictions AS " + select.replace("gold.", ns + "."))
        visible = lambda: spark.table(ns + ".v_purchase_predictions").count()
        self.assertEqual(visible(), 1)
        merge_predictions_delta(spark, score(features, "2026-01-03", "retired"), ns + ".purchase_predictions")
        self.assertEqual(visible(), 1)
        # Same cutoff but updated feature: old score and equal timestamps must disappear.
        updated = features.withColumn("feature_updated_at", F.to_timestamp(F.lit("2026-01-04")))
        merge_purchase_features(updated, policy, ns + ".purchase_features")
        self.assertEqual(visible(), 0)
        merge_predictions_delta(spark, score(updated, "2026-01-04"), ns + ".purchase_predictions")
        self.assertEqual(visible(), 0)
        merge_predictions_delta(spark, score(updated, "2026-01-05"), ns + ".purchase_predictions")
        self.assertEqual(visible(), 1)
        # Late event changes cutoff, so the old feature is invalidated by the real writer.
        changed = prepare_purchase_features(raw.withColumn("observation_time", F.expr("observation_time + INTERVAL 1 SECOND")),
                                            policy, "fixture_late", 5).withColumn(
                                                "feature_updated_at", F.to_timestamp(F.lit("2026-01-06")))
        merge_purchase_features(changed, policy, ns + ".purchase_features")
        self.assertEqual(visible(), 0)
        merge_predictions_delta(spark, score(changed, "2026-01-07"), ns + ".purchase_predictions")
        self.assertEqual(visible(), 1)
        print("ML16_DELTA_FIXTURE_PASS", spark.sparkContext.applicationId, ns, flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
