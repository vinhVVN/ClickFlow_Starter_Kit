"""Kiểm tra adapter khóa session của TV3, không chia lại session."""

from datetime import datetime, timezone
import hashlib
import json
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from machine_learning.session_adapter import build_event_sessions


def tv3_key(source, user_id, user_session):
    payload = json.dumps([source, str(user_id), user_session], separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


class EPPSessionAdapterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("epp-session-adapter")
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

    def test_same_formula_source_isolation_and_missing_session(self):
        t = datetime(2019, 10, 3, 8, 0, tzinfo=timezone.utc)
        events = self.spark.createDataFrame([
            ("e-cos", "cosmetics", 1, "  s1  ", False, t),
            ("e-multi", "multi_category", 1, "s1", False, t),
            ("e-missing", "cosmetics", 2, "   ", True, t),
        ], "event_id string, source_id string, user_id long, user_session string, "
           "session_missing boolean, event_time timestamp")
        sessions = self.spark.createDataFrame([
            (tv3_key("cosmetics", 1, "s1"), "cosmetics"),
            (tv3_key("multi_category", 1, "s1"), "multi_category"),
        ], "session_key string, source_id string")

        result = build_event_sessions(events, sessions)
        rows = {r.event_id: r.session_key for r in result.collect()}
        self.assertEqual(set(rows), {"e-cos", "e-multi"})
        self.assertEqual(rows["e-cos"], tv3_key("cosmetics", 1, "s1"))
        self.assertEqual(rows["e-multi"], tv3_key("multi_category", 1, "s1"))
        self.assertEqual(result.columns, ["event_id", "session_key"])
        print("EPP_SESSION_ADAPTER_PASS: formula/source isolation/missing session")

    def test_rejects_inconsistent_flags_and_unknown_session(self):
        base = [("e1", "cosmetics", 1, "s1", False, datetime(2019, 10, 3, 8))]
        events = self.spark.createDataFrame(base,
            "event_id string, source_id string, user_id long, user_session string, "
            "session_missing boolean, event_time timestamp")
        sessions = self.spark.createDataFrame([], "session_key string, source_id string")
        with self.assertRaisesRegex(ValueError, "không tồn tại"):
            build_event_sessions(events, sessions)

        inconsistent = self.spark.createDataFrame(
            [("e2", "cosmetics", 1, "   ", False, datetime(2019, 10, 3, 8))],
            events.schema,
        )
        with self.assertRaisesRegex(ValueError, "session_missing"):
            build_event_sessions(inconsistent, sessions)


if __name__ == "__main__":
    unittest.main(verbosity=2)
