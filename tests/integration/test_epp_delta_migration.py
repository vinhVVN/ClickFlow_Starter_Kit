"""Delta fixture: current features, cutoff changes and prediction freshness.

Requires Spark 3.5.7, Delta 3.3.2 JARs, Java 11 and localhost sockets.
Run only against the temporary local catalog created below.
"""
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from machine_learning.config import FEATURE_COLUMNS
from machine_learning.gold_writer import merge_purchase_features, prepare_purchase_features

POLICY = 'epp_v4_cosmetics_t05'


class EPPDeltaMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix='clickflow_epp_delta_')
        warehouse = (Path(cls.temp.name) / 'warehouse').as_uri()
        cls.spark = (SparkSession.builder.master('local[2]').appName('epp-delta-migration-fixture')
                     .config('spark.sql.catalogImplementation', 'in-memory')
                     .config('spark.sql.warehouse.dir', warehouse)
                     .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
                     .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.shuffle.partitions', '2')
                     .config('spark.databricks.delta.snapshotPartitions', '2')
                     .config('spark.ui.enabled', 'false').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')
        cls.spark.sql('CREATE DATABASE epp_fixture')
        cls.table = 'epp_fixture.purchase_features'

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temp.cleanup()

    def test_current_snapshot_cutoff_and_fresh_prediction(self):
        start = datetime(2019, 10, 10, 10, 0, tzinfo=timezone.utc)
        base = [(key, 'cosmetics', start, start, start, 5, 'train', 1, None)
                + tuple(1.0 for _ in FEATURE_COLUMNS) for key in ('s1', 's2')]
        schema = ', '.join(['session_key string', 'source_id string', 'session_start timestamp',
                            'session_end timestamp', 'observation_time timestamp',
                            'observation_interaction_count int', 'split string', 'label int',
                            'label_exclusion_reason string'] + [f'{x} double' for x in FEATURE_COLUMNS])
        raw = self.spark.createDataFrame(base, schema)
        first = (prepare_purchase_features(raw, POLICY, 'b1', 5)
                 .withColumn('feature_updated_at', F.to_timestamp(F.lit('2026-01-01 00:00:00'))))
        first.limit(0).write.format('delta').saveAsTable(self.table)
        merge_purchase_features(first, POLICY, self.table)
        old_id = first.filter("session_key = 's1'").first().feature_id

        next_raw = (raw.filter("session_key = 's1'")
                    .withColumn('observation_time', F.expr('observation_time + INTERVAL 1 SECOND')))
        next_features = (prepare_purchase_features(next_raw, POLICY, 'b2', 5)
                         .withColumn('feature_updated_at', F.to_timestamp(F.lit('2026-01-02 00:00:00'))))
        merge_purchase_features(next_features, POLICY, self.table)
        merge_purchase_features(next_features, POLICY, self.table)
        rows = self.spark.table(self.table).select('session_key', 'feature_id', 'is_current').collect()
        self.assertEqual(len(rows), 3)
        self.assertEqual(sum(bool(r.is_current) for r in rows), 1)
        self.assertFalse(next(r.is_current for r in rows if r.feature_id == old_id))
        self.assertFalse(next(r.is_current for r in rows if r.session_key == 's2'))

        current = self.spark.table(self.table).filter('is_current').first()
        predictions = self.spark.createDataFrame([
            (current.feature_id, datetime(2026, 1, 1, tzinfo=timezone.utc)),
            (current.feature_id, datetime(2026, 1, 3, tzinfo=timezone.utc)),
        ], 'feature_id string, scored_at timestamp')
        visible = (predictions.alias('p').join(self.spark.table(self.table).alias('f'), 'feature_id')
                   .filter(F.col('f.is_current') & (F.col('p.scored_at') > F.col('f.feature_updated_at'))))
        self.assertEqual(visible.count(), 1)


if __name__ == '__main__':
    unittest.main()
