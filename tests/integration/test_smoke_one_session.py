"""Local fixture for the bounded T=5 inspection job."""
import hashlib
import json
import unittest
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from machine_learning.jobs.smoke_one_session import run_sample, small
from machine_learning.prefix import build_prefixes
from machine_learning.config import FEATURE_COLUMNS


class OneSessionSmokeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("one-session-fixture")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_t5_vector_and_future_label(self):
        start = datetime(2019, 10, 1, 10)
        key = hashlib.sha256(json.dumps(["cosmetics", "123", "fixture-session"],
                                       separators=(",", ":")).encode()).hexdigest()
        rows = [(f"fixture-{i}", "cosmetics", start + timedelta(minutes=i),
                 "view" if i < 5 else "purchase", 501, 31, 123, "fixture-session", False)
                for i in range(6)]
        events = self.spark.createDataFrame(rows,
            "event_id string, source_id string, event_time timestamp, event_type string, "
            "product_id long, category_id long, user_id long, user_session string, session_missing boolean")
        sessions = self.spark.createDataFrame(
            [(key, "cosmetics", start, start + timedelta(minutes=5), True, False, 6)],
            "session_key string, source_id string, session_start timestamp, session_end timestamp, "
            "is_finalized boolean, is_censored boolean, event_count long")
        progress = self.spark.createDataFrame(
            [("cosmetics", datetime(2019, 10, 1), datetime(2019, 11, 2))],
            "source_id string, coverage_start timestamp, complete_through timestamp")
        row = run_sample(events, sessions, progress)
        self.assertEqual(row.observation_interaction_count, 5)
        self.assertEqual(row.view_count, 5.0)
        self.assertEqual(row.unique_viewed_product_count, 1.0)
        self.assertEqual(row.unique_viewed_category_count, 1.0)
        self.assertEqual(row.observed_duration_minutes, 4.0)
        self.assertEqual(row.label, 1)
        expected = (5.0, 1.0, 4.0, 1.25, 0.0, 0.0, 1.0, 1.0,
                    10.0, 1.0, 0.0, 274.0, 0.0, 0.0)
        self.assertEqual(tuple(row[name] for name in FEATURE_COLUMNS), expected)
        with self.assertRaisesRegex(RuntimeError, "giới hạn"):
            small(events, 2)
        with self.assertRaises(ValueError):
            build_prefixes(events, sessions, None, observation_windows=(5, 5))


if __name__ == "__main__":
    unittest.main()
