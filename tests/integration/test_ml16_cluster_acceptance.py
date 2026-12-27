"""Small T11/T12 oracles, runnable on local Spark or an existing YARN session."""
from datetime import datetime, timezone
import importlib.util
from pathlib import Path
import unittest

from pyspark.sql import SparkSession, functions as F

from machine_learning.acceptance import audit_temporal_labels
from machine_learning.config import FEATURE_COLUMNS
from machine_learning.gold_writer import prepare_purchase_features
from machine_learning.ml11_snapshot import ml11_snapshot
from machine_learning.session_split import assign_session_split


def load_fixture_module():
    path = Path(__file__).with_name("test_ml11_snapshot.py")
    spec = importlib.util.spec_from_file_location("ml11_test_fixture", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ML16ClusterOracleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()
        cls.owns_session = cls.spark is None
        if cls.owns_session:
            cls.spark = (SparkSession.builder.master("local[2]").appName("ml16-oracle")
                         .config("spark.sql.session.timeZone", "UTC")
                         .config("spark.sql.shuffle.partitions", "2")
                         .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        if cls.owns_session:
            cls.spark.stop()

    def test_future_mutation_and_full_f14_oracle(self):
        events, sessions, progress = load_fixture_module().fixture(self.spark)
        original = {}
        for mutated in (False, True):
            # Same session times and event identities; change only the post-cutoff purchase.
            e = events.withColumn("event_type", F.when(
                (F.col("event_id") == "buyer-5") & F.lit(mutated), F.lit("view"))
                .otherwise(F.col("event_type")))
            with ml11_snapshot(e, sessions, progress, 5) as (features, stats):
                self.assertEqual(stats["feature_count"], 3)
                self.assertEqual(stats["audit_by_status"]["interaction_tie_at_cutoff"], 1)
                self.assertEqual(stats["audit_by_status"]["purchase_at_or_before_cutoff"], 1)
                gold = prepare_purchase_features(features, "epp_v4_cosmetics_t05", "fixture", 5)
                rows = gold.collect()  # Only three fixture rows, never production data.
                actual = {r.session_key: (tuple(r[c] for c in FEATURE_COLUMNS), r.label) for r in rows}
                expected = (3, 2, 4, .75, .5, 0, 1, 1, 9, 3, 0, 283, 1, 1)
                for vector, _ in actual.values():
                    self.assertEqual(vector, expected)
                self.assertEqual(sum(label is None for _, label in actual.values()), 1)
                if not mutated:
                    original = actual
                    self.assertEqual(sum(label == 1 for _, label in actual.values()), 1)
                else:
                    self.assertEqual({k: v[0] for k, v in actual.items()}, {k: v[0] for k, v in original.items()})
                    self.assertEqual(sum(label == 1 for _, label in actual.values()), 0)
                audit = audit_temporal_labels(gold, e, sessions, progress, 5)
                self.assertEqual(audit["rows"], 3)

    def test_temporal_boundary_and_censoring(self):
        def ts(value):
            return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
        sessions = self.spark.createDataFrame([
            ("train", "cosmetics", ts("2019-12-31T22:00:00"), ts("2019-12-31T22:05:00"), True, False),
            ("boundary", "cosmetics", ts("2019-12-31T23:00:00"), ts("2019-12-31T23:30:00"), True, False),
            ("validation", "cosmetics", ts("2020-01-01T01:00:00"), ts("2020-01-01T01:05:00"), True, False),
            ("censored", "cosmetics", ts("2020-02-01T01:00:00"), ts("2020-02-01T01:05:00"), True, True),
        ], "session_key string, source_id string, session_start timestamp, session_end timestamp, is_finalized boolean, is_censored boolean")
        progress = self.spark.createDataFrame([("cosmetics", ts("2019-10-01T00:00:00"), ts("2020-03-01T00:00:00"))],
                                             "source_id string, coverage_start timestamp, complete_through timestamp")
        result = {r.session_key: r.split for r in assign_session_split(sessions, progress).collect()}
        self.assertEqual(result, {"train": "train", "validation": "validation", "boundary": None, "censored": None})


if __name__ == "__main__":
    unittest.main(verbosity=2)
