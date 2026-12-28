"""Kiểm thử bàn giao TV3 fact_events/fact_sessions vào EPP v4.

Fixture dùng đúng các trường khóa của Silver: fact_events vẫn chưa có
session_key; adapter phải tái tạo khóa TV3 rồi pipeline mới được chạy.
"""

from datetime import datetime, timedelta, timezone
import hashlib
import json
import unittest

from pyspark.sql import SparkSession

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS
from machine_learning.pipeline import build_epp_dataset
from machine_learning.session_adapter import build_event_sessions


def utc(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


def tv3_key(source_id, user_id, user_session):
    payload = json.dumps([source_id, str(user_id), user_session.strip()],
                         ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class EPPV3HandoffTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("epp-tv3-handoff-fixture")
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

    def test_tv3_raw_events_to_epp_features_and_labels(self):
        start = utc("2019-10-10T10:00:00")
        event_rows, session_rows, progress_rows = [], [], []
        expected_keys = {}

        for name, user_id, purchase in (("buyer", 101, True), ("nonbuyer", 202, False)):
            user_session = f"  {name}-raw-session\t"
            key = tv3_key("cosmetics", user_id, user_session)
            expected_keys[name] = key
            interaction_count = 8
            purchase_time = start + timedelta(minutes=interaction_count)
            end = purchase_time if purchase else start + timedelta(minutes=interaction_count - 1)
            session_event_count = interaction_count + int(purchase)
            session_rows.append((
                key, "cosmetics", str(user_id), start, end, start.date(),
                int((end - start).total_seconds()), session_event_count,
                interaction_count, 0, 0, int(purchase), 1, purchase, True,
                False, "tv3-fixture-batch",
            ))
            for i in range(interaction_count):
                event_rows.append((
                    f"tv3-{name}-view-{i}", "cosmetics", start + timedelta(minutes=i),
                    "view", 501, 31, user_id, user_session, False,
                ))
            if purchase:
                event_rows.append((
                    f"tv3-{name}-purchase", "cosmetics", purchase_time,
                    "purchase", None, None, user_id, user_session, False,
                ))

        # Một event lỗi/mất session phải bị loại khỏi mapping, không được tự gán.
        event_rows.append((
            "tv3-missing-session", "cosmetics", start + timedelta(minutes=1),
            "view", 999, 31, 303, None, True,
        ))
        progress_rows.append(("cosmetics", start - timedelta(minutes=30),
                              utc("2020-03-02T00:00:00")))

        events = self.spark.createDataFrame(event_rows, (
            "event_id string, source_id string, event_time timestamp, event_type string, "
            "product_id long, category_id long, user_id long, user_session string, "
            "session_missing boolean"
        ))
        sessions = self.spark.createDataFrame(session_rows, (
            "session_key string, source_id string, user_key string, session_start timestamp, "
            "session_end timestamp, session_date date, duration_seconds long, event_count long, "
            "view_count long, cart_count long, remove_count long, purchase_count long, "
            "unique_products long, has_purchase boolean, is_finalized boolean, "
            "is_censored boolean, updated_batch_id string"
        ))
        progress = self.spark.createDataFrame(
            progress_rows, "source_id string, coverage_start timestamp, complete_through timestamp")

        mapping = build_event_sessions(events, sessions)
        self.assertEqual(mapping.count(), 17)  # 8 + 9; missing event bị loại
        self.assertEqual(mapping.filter("event_id = 'tv3-missing-session'").count(), 0)
        linked_keys = {row.session_key for row in mapping.select("session_key").distinct().collect()}
        self.assertEqual(linked_keys, set(expected_keys.values()))

        output = build_epp_dataset(events, sessions, progress, mapping)
        rows = output.features.orderBy("session_key", "observation_interaction_count").collect()
        self.assertEqual(len(rows), 2 * len(OBSERVATION_WINDOWS))
        self.assertEqual({row.session_key for row in rows}, set(expected_keys.values()))
        self.assertEqual({row.label for row in rows if row.session_key == expected_keys["buyer"]}, {1})
        self.assertEqual({row.label for row in rows if row.session_key == expected_keys["nonbuyer"]}, {0})
        self.assertTrue(all(row.label_exclusion_reason is None for row in rows))
        self.assertTrue(all(row.split == "train" for row in rows))
        self.assertTrue(all(hasattr(row, name) for row in rows for name in FEATURE_COLUMNS))
        self.assertEqual(output.audit.filter("status = 'eligible'").count(), 14)
        self.assertEqual(output.audit.count(), 14)
        self.assertNotIn("user_session", output.features.columns)
        self.assertNotIn("event_id", output.features.columns)
        print("EPP_TV3_HANDOFF_PASS: raw TV3 events -> adapter -> 2 sessions x T=2..8, f14, labels 1/0")


if __name__ == "__main__":
    unittest.main(verbosity=2)
