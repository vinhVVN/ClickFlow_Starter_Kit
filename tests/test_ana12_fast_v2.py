"""Local, read-only transformation tests: no Delta/HDFS/table writes."""
import os
import tempfile
import unittest
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipelines.sessions.build_sessions import (
    fast_session_keys, session_products, dimension,
)
from pipelines.sessions.reconstruct_sessions import session_frame


class FastANA12Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        cls.tmp = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("ana12-fast-v2-fixture")
                     .config("spark.ui.enabled", "false")
                     .config("spark.eventLog.enabled", "false")
                     .config("spark.hadoop.fs.defaultFS", "file:///")
                     .config("spark.sql.catalogImplementation", "in-memory")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.warehouse.dir", cls.tmp.name)
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        if cls.spark.sparkContext.master != "local[2]":
            raise RuntimeError("Fixture must run locally")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    @staticmethod
    def ts(s):
        return datetime.fromisoformat(s)

    def progress(self, end):
        return self.spark.createDataFrame(
            [("cosmetics", self.ts("2020-02-01 00:00:00"), self.ts(end))],
            "source_id string, coverage_start timestamp, complete_through timestamp",
        )

    def fixture(self):
        raw = [
            ("stable", "2020-02-23 11:00:00", "view", "p1", "old", False),
            ("boundary", "2020-02-25 23:45:00", "cart", "p2", "old", False),
            ("cross", "2020-02-25 23:50:00", "view", "p3", "old", False),
            ("cross", "2020-02-26 00:10:00", "cart", "p3", "b_anchor", False),
            ("cross", "2020-02-26 00:20:00", "purchase", "p3", "b_other", False),
            ("second", "2020-02-26 12:00:00", "view", "p4", "b_other", False),
            (None, "2020-02-26 13:00:00", "view", "p5", "b_other", True),
        ]
        return self.spark.createDataFrame(
            [(k, "cosmetics", "u", self.ts(t), e, p, b, missing)
             for k, t, e, p, b, missing in raw],
            "session_key string, source_id string, user_key string, event_time timestamp, "
            "event_type string, product_key string, batch_id string, missing boolean",
        )

    def test_all_batches_coverage_and_reference_parity(self):
        events = self.fixture()
        old_events = events.where("batch_id = 'old' AND NOT missing")
        old = session_frame(old_events, self.progress("2020-02-26 00:00:00"), "old")
        current = self.progress("2020-02-27 00:00:00")
        route = events.where(F.col("batch_id").isin("b_anchor", "b_other"))
        keys = fast_session_keys(route, old, current)
        self.assertEqual({r.session_key for r in keys.collect()},
                         {"boundary", "cross", "second"})
        full_events = events.where("NOT missing")
        scope = full_events.join(keys, "session_key", "left_semi")
        fast_sessions = session_frame(scope, current, "b_anchor")
        reference = session_frame(full_events, current, "b_anchor")
        expected = reference.join(keys, "session_key", "left_semi")
        self.assertEqual(set(fast_sessions.collect()), set(expected.collect()))
        fast_pairs = session_products(scope, fast_sessions, "b_anchor")
        ref_pairs = session_products(full_events, reference, "b_anchor")
        self.assertEqual(set(fast_pairs.collect()),
                         set(ref_pairs.join(keys, "session_key", "left_semi").collect()))
        # Retry after sessions committed: coverage-only keys already complete;
        # both new batch IDs remain in scope and cross-day facts are rebuilt.
        retried = fast_session_keys(route, reference, current)
        self.assertEqual({r.session_key for r in retried.collect()}, {"cross", "second"})

    def test_product_history_retains_last_known_metadata(self):
        rows = [
            ("p", "cosmetics", 1, self.ts("2020-02-25 10:00:00"), "old", 10, "beauty", "brand"),
            ("p", "cosmetics", 1, self.ts("2020-02-26 10:00:00"), "new", 10, "unknown", ""),
            ("other", "cosmetics", 2, self.ts("2020-02-25 11:00:00"), "old2", 20, "other", "other"),
        ]
        events = self.spark.createDataFrame(
            rows, "product_key string, source_id string, product_id long, event_time timestamp, "
                  "event_id string, category_id long, category_code string, brand string"
        )
        keys = events.where("event_id = 'new'").select("product_key").distinct()
        scoped = dimension(events.join(keys, "product_key", "left_semi"), "batch")
        full = dimension(events, "batch").join(keys, "product_key", "left_semi")
        self.assertEqual(set(scoped.collect()), set(full.collect()))
        row = scoped.first()
        self.assertEqual((row.category_code, row.brand), ("beauty", "brand"))


if __name__ == "__main__":
    unittest.main()
