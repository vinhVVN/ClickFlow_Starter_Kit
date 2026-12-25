"""Test xuyên suốt EPP v4 với hai session fixture, không cần session thật."""

from datetime import datetime, timedelta, timezone
import unittest

from pyspark.sql import SparkSession

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS
from machine_learning.pipeline import build_epp_dataset


def utc(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


class EPPPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("epp-pipeline-fixture")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        if cls.spark.version != "3.5.7":
            raise RuntimeError("Cần Spark 3.5.7 theo repo")

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "spark"):
            cls.spark.stop()

    def test_full_flow_labels_features_audit_and_source_scope(self):
        start = utc("2019-10-10T10:00:00")
        event_rows, session_rows, mapping_rows = [], [], []
        for name, purchase in (("buyer", True), ("nonbuyer", False)):
            interaction_count = 9 if purchase else 8
            count = interaction_count + int(purchase)
            end = start + timedelta(minutes=interaction_count - 1)
            session_rows.append((name, "cosmetics", start, end, True, False, count))
            for i in range(interaction_count):
                event_id = f"e2e-{name}-{i}"
                event_rows.append((event_id, "cosmetics", start + timedelta(minutes=i),
                                   "view", 501, 31, 12.5))
                mapping_rows.append((event_id, name))
            if purchase:
                event_id = f"e2e-{name}-purchase"
                event_rows.append((event_id, "cosmetics", end, "purchase", None, None, None))
                mapping_rows.append((event_id, name))

        events = self.spark.createDataFrame(event_rows,
            "event_id string, source_id string, event_time timestamp, event_type string, "
            "product_id long, category_id long, price double")
        sessions = self.spark.createDataFrame(session_rows,
            "session_key string, source_id string, session_start timestamp, session_end timestamp, "
            "is_finalized boolean, is_censored boolean, event_count long")
        mapping = self.spark.createDataFrame(mapping_rows, "event_id string, session_key string")
        progress = self.spark.createDataFrame(
            [("cosmetics", start - timedelta(minutes=30), start + timedelta(days=2))],
            "source_id string, coverage_start timestamp, complete_through timestamp")

        output = build_epp_dataset(events, sessions, progress, mapping)
        rows = output.features.orderBy("session_key", "observation_interaction_count").collect()
        audit = output.audit
        self.assertEqual(len(rows), 2 * len(OBSERVATION_WINDOWS))
        self.assertEqual(audit.count(), 2 * len(OBSERVATION_WINDOWS))
        self.assertEqual(output.popularity.count(), 1)
        for row in rows:
            self.assertEqual(row.source_id, "cosmetics")
            self.assertEqual(row.label, 1 if row.session_key == "buyer" else 0)
            self.assertIsNone(row.label_exclusion_reason)
            self.assertEqual(row.view_count, float(row.observation_interaction_count))
            self.assertAlmostEqual(row.observed_duration_minutes,
                                   float(row.observation_interaction_count - 1), places=9)
            self.assertEqual(row.unique_viewed_product_count, 1.0)
            self.assertEqual(row.unique_viewed_category_count, 1.0)
            self.assertTrue(all(isinstance(row[name], float) for name in FEATURE_COLUMNS
                                if row[name] is not None))
        self.assertEqual({row.status for row in audit.collect()}, {"eligible"})
        print("EPP_PIPELINE_PASS: 2 sessions × T=2..8; f14; labels 1/0; audit eligible")


if __name__ == "__main__":
    unittest.main(verbosity=2)
