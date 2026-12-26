"""Fixture ML11 local[2] hoặc YARN qua submit.sh. Không đọc/ghi bảng dùng chung."""

from datetime import datetime, timedelta, timezone
import hashlib
import json
import sys
import unittest

from pyspark.sql import SparkSession
from machine_learning.config import FEATURE_COLUMNS
from machine_learning.gold_writer import prepare_purchase_features
from machine_learning.ml11_snapshot import ml11_snapshot


def fixture(spark, long_tail=0):
    t = datetime(2019, 10, 10, 9, tzinfo=timezone.utc)
    events, sessions = [], []
    # Cả hai view không có session, view thiếu product vẫn vào mẫu số.
    for n, product in enumerate((100, None)):
        events.append((f"history-{n}", "cosmetics", t - timedelta(days=1), "view",
                       product, 1, 42, None, True))
    for name in ("buyer", "nonbuyer", "tie", "early", "short", "incomplete", "censored"):
        key = hashlib.sha256(json.dumps(["cosmetics", "42", name], separators=(",", ":")).encode()).hexdigest()
        rows = [(0, "view", 100), (0, "cart", 101), (1, "view", 100),
                (2, "remove_from_cart", 100), (4, "view", 102)]
        if name == "short":
            rows = rows[:4]
        if name == "tie":
            rows.append((4, "view", 103))
        if name in ("buyer", "early"):
            rows.append((4 if name == "early" else 5, "purchase", 102))
        if name == "buyer":
            # Nhiều timestamp tương lai không được làm đổi f14 tại T=5.
            rows.extend((6 + i / 1000, "view", 999) for i in range(long_tail))
        if name == "tie":
            # Không được cắt mất các event đồng thời khi tối ưu top-K timestamp.
            rows.extend((4, "cart", 999) for _ in range(long_tail))
        end = t + timedelta(minutes=rows[-1][0])
        sessions.append((key, "cosmetics", t, end, True, name == "censored",
                         len(rows) + int(name == "incomplete")))
        for n, (minute, kind, product) in enumerate(rows):
            events.append((f"{name}-{n}", "cosmetics", t + timedelta(minutes=minute),
                           kind, product, 1, 42, " " + name + " ", False))
    return (
        spark.createDataFrame(events, "event_id string, source_id string, event_time timestamp, "
                              "event_type string, product_id long, category_id long, user_id long, "
                              "user_session string, session_missing boolean"),
        spark.createDataFrame(sessions, "session_key string, source_id string, session_start timestamp, "
                              "session_end timestamp, is_finalized boolean, is_censored boolean, event_count long"),
        spark.createDataFrame([("cosmetics", t - timedelta(days=3), t + timedelta(days=3))],
                              "source_id string, coverage_start timestamp, complete_through timestamp"),
    )


class ML11SnapshotTests(unittest.TestCase):
    def test_snapshot(self):
        self.check_snapshot()

    def test_long_session_and_large_cutoff_tie_preserve_f14(self):
        self.check_snapshot(long_tail=2000)

    def check_snapshot(self, long_tail=0):
        spark = SparkSession.getActiveSession()
        if spark is None:
            spark = (SparkSession.builder.master("local[2]").appName("ml11-fixture")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
            self.addCleanup(spark.stop)
        self.assertEqual(spark.version, "3.5.7")
        sc = spark.sparkContext
        before = sc._jsc.getPersistentRDDs().size()
        with ml11_snapshot(*fixture(spark, long_tail), 5) as (features, stats):
            self.assertEqual(spark.conf.get("spark.sql.maxPlanStringLength"), "8192")
            self.assertEqual(stats["audit_by_status"], {
                "eligible": 3, "purchase_at_or_before_cutoff": 1, "interaction_tie_at_cutoff": 1,
                "insufficient_interactions": 1, "no_valid_split": 1,
            })
            self.assertEqual(stats["event_count"] - stats["mapped_event_count"], 2)
            self.assertEqual(stats["audit_count"], 7)
            self.assertEqual(stats["feature_count"], 3)
            self.assertEqual(stats["session_size_stats"]["max_session_events"], 6 + long_tail)
            self.assertFalse(features.storageLevel.useMemory)
            self.assertTrue(features.storageLevel.useDisk)
            gold = prepare_purchase_features(features, "epp_v4_cosmetics_t05", "fixture", 5)
            rows = gold.collect()  # Chỉ thu ba dòng của fixture.
            self.assertEqual(len(rows), 3)
            self.assertEqual({r.label for r in rows}, {0, 1, None})
            self.assertEqual(len({r.feature_id for r in rows}), 3)
            for row in rows:
                self.assertEqual(row.split, "train")
                self.assertEqual(row.label_exclusion_reason,
                                 "incomplete_session_events" if row.label is None else None)
                expected = (3, 2, 4, 0.75, 0.5, 0, 1, 1, 9, 3, 0, 283, 1, 1)
                self.assertEqual(tuple(row[c] for c in FEATURE_COLUMNS), expected)
        self.assertEqual(sc._jsc.getPersistentRDDs().size(), before)
        print("ML11_FIXTURE_PASS", sc.applicationId, flush=True)


if __name__ == "__main__":
    if "--config" in sys.argv:
        from common.config_loader import cli_args, load_config
        from common.spark_session import get_spark
        args = cli_args("ML11 fixture on YARN")
        session = get_spark(load_config(args.config), "clickflow-ml11-fixture")
        try:
            unittest.main(argv=[sys.argv[0]], verbosity=2)
        finally:
            session.stop()
    else:
        unittest.main(verbosity=2)
