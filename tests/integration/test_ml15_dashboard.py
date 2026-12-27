"""Execute the shipped ML15 SQL against isolated, small Spark fixtures."""
import re
import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from dashboard.build_ml15 import specification

ROOT = Path(__file__).resolve().parents[2]
POLICY = 'epp_v4_cosmetics_t05'
MODEL = f'random_forest_{POLICY}_train1'
BASELINE = f'constant_baseline_{POLICY}_train1'


def queries():
    text = (ROOT / 'dashboard/ml15_ml_dashboard.sql').read_text()
    return {name: sql.strip().rstrip(';').replace('gold.', 'ml15_fixture.').replace('silver.', 'ml15_fixture.')
            for name, sql in re.findall(r'-- name: (\w+)\n(.*?)(?=\n-- name: |\Z)', text, re.S)}


class ML15DashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix='ml15_')
        cls.spark = (SparkSession.builder.master('local[2]').appName('ml15-sql-fixture')
                     .config('spark.sql.catalogImplementation', 'in-memory')
                     .config('spark.sql.warehouse.dir', Path(cls.temp.name).as_uri())
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.shuffle.partitions', '2')
                     .config('spark.ui.enabled', 'false').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')
        cls.spark.sql('CREATE DATABASE ml15_fixture')
        cls.sql = queries()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temp.cleanup()

    def setUp(self):
        self.t = datetime(2026, 12, 26, tzinfo=timezone.utc)
        self.old = datetime(2026, 12, 25, tzinfo=timezone.utc)
        self.obs = datetime(2020, 2, 1, tzinfo=timezone.utc)
        self.registry = [(MODEL, 'cosmetics', 'random_forest', POLICY, .5, self.t, 'train1', 'ACTIVE'),
                         ('other_source', 'multi_category', 'random_forest', POLICY, .5, self.t, 'other', 'ACTIVE'),
                         ('other_policy', 'cosmetics', 'random_forest', 'other', .5, self.t, 'other', 'ACTIVE')]
        self.features = [(k, src, policy, current, updated, split, label) for k, src, policy, current, updated, split, label in [
            ('a', 'cosmetics', POLICY, True, self.old, 'test', 0),
            ('b', 'cosmetics', POLICY, True, self.old, 'test', 1),
            ('c', 'cosmetics', POLICY, True, self.old, 'validation', None),
            ('stale', 'cosmetics', POLICY, True, self.t, 'test', 1),
            ('retired', 'cosmetics', POLICY, False, self.old, 'test', 0),
            ('source', 'multi_category', POLICY, True, self.old, 'test', 1),
            ('policy', 'cosmetics', 'other', True, self.old, 'test', 1)]]
        self.predictions = [(k, 'session_'+k, src, self.obs, model, prob, pred, self.t, 'batch1')
            for k, src, model, prob, pred in [
                ('a', 'cosmetics', MODEL, 0., 0), ('b', 'cosmetics', MODEL, 1., 1),
                ('c', 'cosmetics', MODEL, .5, 1), ('stale', 'cosmetics', MODEL, .9, 1),
                ('retired', 'cosmetics', MODEL, .2, 0), ('source', 'multi_category', 'other_source', .9, 1),
                ('policy', 'cosmetics', 'other_policy', .9, 1)]]
        self.evaluation = [(m, split, 10, 2, .5, .4, .5, .44, .7, .6, 3., self.t)
                           for m in (MODEL, BASELINE, 'unrelated') for split in ('validation', 'test')]
        self.install()

    def install(self):
        definitions = [
            ('source_progress', [('cosmetics', datetime(2019,10,1,tzinfo=timezone.utc), datetime(2020,2,26,tzinfo=timezone.utc), self.t)],
             'source_id string, coverage_start timestamp, complete_through timestamp, updated_at timestamp'),
            ('model_registry', self.registry, 'model_version string, source_id string, model_type string, policy_version string, threshold double, trained_at timestamp, training_snapshot string, status string'),
            ('purchase_features', self.features, 'feature_id string, source_id string, policy_version string, is_current boolean, feature_updated_at timestamp, split string, label int'),
            ('purchase_predictions', self.predictions, 'feature_id string, session_key string, source_id string, observation_time timestamp, model_version string, probability double, prediction int, scored_at timestamp, batch_id string'),
            ('ml_evaluation', self.evaluation, 'model_version string, split string, eligible_count long, positive_count long, threshold double, precision double, recall double, f1 double, roc_auc double, pr_auc double, training_seconds double, evaluated_at timestamp')]
        # Local disposable Parquet tables only; never references the production catalog.
        for name, rows, schema in definitions:
            self.spark.createDataFrame(rows, schema).write.mode('overwrite').saveAsTable('ml15_fixture.'+name)
        # Execute the exact production view SELECT with only the schema namespace changed.
        ddl = (ROOT / 'contracts/create_tables.sql').read_text()
        view = re.search(r'CREATE VIEW IF NOT EXISTS gold.v_purchase_predictions AS (.*?);', ddl, re.S).group(1)
        self.spark.sql('CREATE OR REPLACE VIEW ml15_fixture.v_purchase_predictions AS '+view.replace('gold.', 'ml15_fixture.'))

    def test_counts_boundaries_and_no_identifiers(self):
        ready = self.spark.sql(self.sql['readiness']).first()
        self.assertEqual((ready.active_models, ready.scored_rows, ready.status), (1, 3, 'OK'))
        overview = self.spark.sql(self.sql['overview']).first()
        self.assertAlmostEqual(float(overview.predicted_buyer_rate), 2/3)
        self.assertAlmostEqual(overview.avg_probability, .5)
        buckets = {r.bucket_id: r.session_count for r in self.spark.sql(self.sql['distribution']).collect()}
        self.assertEqual(len(buckets), 10)
        self.assertEqual((buckets[0], buckets[5], buckets[9], sum(buckets.values())), (1, 1, 1, 3))
        daily = self.spark.sql(self.sql['prediction_daily'])
        self.assertFalse({'feature_id', 'session_key', 'user_id'} & set(daily.columns))
        daily.createOrReplaceTempView('ml15_daily')
        filtered = self.spark.sql("SELECT SUM(predicted_buyers)*1.0/SUM(scored_sessions) AS rate FROM ml15_daily WHERE split='test'").first()
        self.assertAlmostEqual(float(filtered.rate), .5)
        self.assertEqual(self.spark.sql(self.sql['trend']).first().scored_sessions, 3)
        audit = self.spark.sql(self.sql['audit']).collect()
        self.assertEqual(len(audit), 1)
        self.assertEqual(audit[0].labeled_sessions, 2)
        self.assertEqual(self.spark.sql(self.sql['model_metadata']).count(), 1)
        self.assertEqual(self.spark.sql(self.sql['coverage']).first().complete_through.astimezone(timezone.utc),
                         datetime(2020,2,26,tzinfo=timezone.utc))

    def test_date_and_split_filters_recompute_weighted_ratios(self):
        self.spark.sql(self.sql['prediction_daily']).createOrReplaceTempView('ml15_daily')
        for split, count, rate in [('train', 0, None), ('test', 2, .5), ('validation', 1, 1.)]:
            row = self.spark.sql(f"""SELECT COALESCE(SUM(scored_sessions),0) AS n,
                SUM(predicted_buyers)*1.0/NULLIF(SUM(scored_sessions),0) AS rate
                FROM ml15_daily WHERE split='{split}' AND observation_date=DATE '2020-02-01'""").first()
            self.assertEqual(row.n, count)
            if rate is None:
                self.assertIsNone(row.rate)
            else:
                self.assertAlmostEqual(float(row.rate), rate)
        empty = self.spark.sql("""SELECT SUM(probability_sum)/NULLIF(SUM(scored_sessions),0) AS probability
                                  FROM ml15_daily WHERE observation_date=DATE '2030-01-01'""").first()
        self.assertIsNone(empty.probability)
        histogram = specification()['datasets']['histogram']['sql'].replace('gold.', 'ml15_fixture.')
        self.spark.sql(histogram).createOrReplaceTempView('ml15_histogram')
        rows = self.spark.sql("SELECT bucket_id, SUM(scored_sessions) AS n FROM ml15_histogram WHERE observation_date=DATE '2020-02-01' GROUP BY bucket_id").collect()
        self.assertEqual(len(rows), 10)
        self.assertEqual(sum(r.n for r in rows), 3)
        self.assertEqual({r.bucket_id for r in rows if r.n}, {0, 5, 9})

    def test_evaluation_same_run_missing_remains_null(self):
        self.evaluation = [r for r in self.evaluation if (r[0], r[1]) != (BASELINE, 'test')]
        self.install()
        rows = self.spark.sql(self.sql['evaluation']).collect()
        self.assertEqual(len(rows), 4)
        missing = [r for r in rows if r.evaluation_status == 'MISSING_EVALUATION']
        self.assertEqual(len(missing), 1)
        self.assertIsNone(missing[0].pr_auc)
        self.assertIsNone(missing[0].eligible_count)
        self.assertEqual({r.model_version for r in rows}, {MODEL, BASELINE})

    def test_duplicate_and_invalid_scores_fail_readiness(self):
        self.predictions.append(self.predictions[0])
        self.install()
        self.assertEqual(self.spark.sql(self.sql['readiness']).first().status, 'DUPLICATE_KEYS')
        self.predictions = self.predictions[:-1]
        row = list(self.predictions[0]); row[5] = float('nan'); self.predictions[0] = tuple(row)
        self.install()
        self.assertEqual(self.spark.sql(self.sql['readiness']).first().status, 'INVALID_SCORES')

    def test_empty_and_multiple_active(self):
        self.predictions = []
        self.install()
        self.assertEqual(self.spark.sql(self.sql['readiness']).first().status, 'EMPTY_PREDICTIONS')
        self.assertIsNone(self.spark.sql(self.sql['overview']).first().predicted_buyer_rate)
        row = list(self.registry[0]); row[0] = 'duplicate_active'; self.registry.append(tuple(row))
        self.install()
        self.assertEqual(self.spark.sql(self.sql['readiness']).first().status, 'CHECK_ACTIVE_MODEL')
        self.assertEqual(self.spark.sql(self.sql['evaluation']).count(), 0)

if __name__ == '__main__':
    unittest.main()
