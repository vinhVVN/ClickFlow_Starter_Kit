"""Fixture prefix: đối soát hàm Pandas thật, không cần Delta/cluster."""

import ast
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import unittest

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, functions as F

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS
from machine_learning.prefix import build_prefixes


def collected_utc(value):
    """PySpark collect trả datetime theo timezone máy; đổi về UTC để so Pandas."""
    return value.astimezone(timezone.utc).replace(tzinfo=None) if value is not None else None


class EPPPrefixTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("epp-prefix-fixture")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        if cls.spark.version != "3.5.7":
            raise RuntimeError("Cần Spark 3.5.7 theo repo")
        path = Path(__file__).resolve().parents[2] / "machine_learning/notebooks/epp_cosmetics/01_sessionization.ipynb"
        namespace = {"pd": pd, "np": np, "TIME_COLUMN": "event_time_utc", "FEATURE_COLUMNS": list(FEATURE_COLUMNS)}
        functions = {"prepare_feature_events", "build_features_at_t"}
        for cell in json.loads(path.read_text())["cells"]:
            if cell.get("cell_type") != "code":
                continue
            source = "".join(cell["source"])
            if not any(f"def {name}(" in source for name in functions):
                continue
            for node in ast.parse(source).body:
                if isinstance(node, ast.FunctionDef) and node.name in functions:
                    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
        cls.prepare_oracle = staticmethod(namespace["prepare_feature_events"])
        cls.feature_oracle = staticmethod(namespace["build_features_at_t"])

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "spark"):
            cls.spark.stop()

    def fixture(self):
        base = datetime(2019, 10, 10, 10, tzinfo=timezone.utc)
        specs = {
            "linear": [(i, ["view", "cart", "remove_from_cart"][i % 3]) for i in range(9)] + [(11, "purchase")],
            "tie": [(0, "view"), (1, "cart"), (1, "view"), (2, "remove_from_cart")],
            "at": [(0, "view"), (1, "cart"), (1, "purchase"), (2, "view")],
            "before": [(0, "purchase"), (1, "view"), (2, "cart")],
            "cart_only": [(0, "cart"), (1, "remove_from_cart"), (2, "cart")],
            "short": [(0, "view")],
            "no_split": [(0, "view"), (1, "cart")],
            "duplicate_content": [(0, "view"), (0, "view"), (1, "cart")],
            "other_source": [(0, "view"), (1, "cart")],
            "empty_session": [],
        }
        events, sessions, mapping = [], [], []
        for key, steps in specs.items():
            source = "multi_category" if key == "other_source" else "cosmetics"
            sessions.append((key, source, base, None if key == "no_split" else "train"))
            for minute, event_type in steps:
                index = len(events)
                event_id = f"fixture-{index:03d}"
                events.append((event_id, source, base + timedelta(minutes=minute), event_type,
                               "101", "20", "fixture.parquet", index))
                mapping.append((event_id, key))
        return events, sessions, mapping

    def frames(self, events, sessions, mapping):
        return (
            self.spark.createDataFrame(events, "event_id string, source_id string, event_time timestamp, event_type string, product_id string, category_id string, source_file string, source_record_number long"),
            self.spark.createDataFrame(sessions, "session_key string, source_id string, session_start timestamp, split string"),
            self.spark.createDataFrame(mapping, "event_id string, session_key string"),
        )

    def pandas_inputs(self, events, sessions, mapping):
        pdf = pd.DataFrame(events, columns=["event_id", "source_id", "event_time_utc", "event_type", "product_id", "category_id", "source_file", "source_record_number"])
        pdf = pdf.merge(pd.DataFrame(mapping, columns=["event_id", "session_id"]), on="event_id")
        pdf = pdf.loc[pdf.source_id.eq("cosmetics")].copy()
        pdf["event_time_utc"] = pd.to_datetime(pdf.event_time_utc, utc=True)
        summary = pd.DataFrame(sessions, columns=["session_id", "source_id", "session_start_time_utc", "dataset_split"])
        summary = summary.loc[summary.source_id.eq("cosmetics")].copy()
        first = pdf.loc[pdf.event_type.eq("purchase")].groupby("session_id").event_time_utc.min()
        summary["first_purchase_time_utc"] = pd.to_datetime(summary.session_id.map(first), utc=True)
        summary["purchase_label"] = summary.first_purchase_time_utc.notna().astype(int)
        popularity = pd.DataFrame([("cosmetics", "101", 0.25)], columns=["source_id", "product_id", "popularity"])
        return self.prepare_oracle(pdf, popularity), summary

    def test_notebook_cutoffs_events_dwell_and_audit(self):
        events, sessions, mapping = self.fixture()
        prefix, observations, audit = build_prefixes(*self.frames(events, sessions, mapping))
        actual_prefix = prefix.collect()
        actual_obs = {(r.session_key, r.observation_interaction_count): r for r in observations.collect()}
        actual_audit = {(r.session_key, r.observation_interaction_count): r.status for r in audit.collect()}
        prepared, summary = self.pandas_inputs(events, sessions, mapping)
        expected_keys = set()
        for t in OBSERVATION_WINDOWS:
            expected = self.feature_oracle(prepared, summary, t)
            for row in expected.itertuples():
                key = (row.session_id, t)
                expected_keys.add(key)
                cutoff = row.observation_time_utc.tz_localize(None).to_pydatetime()
                self.assertEqual(collected_utc(actual_obs[key].observation_time), cutoff)
                expected_events = prepared.loc[prepared.session_id.eq(row.session_id)
                                               & prepared.event_time_utc.le(row.observation_time_utc)]
                got = [r for r in actual_prefix if (r.session_key, r.observation_interaction_count) == key]
                self.assertEqual({r.event_id for r in got}, set(expected_events.event_id))
                self.assertEqual(len(got), t)
                self.assertEqual(sum(r.event_type == "view" for r in got), row.view_count)
                self.assertEqual(sum(r.event_type == "cart" for r in got), row.cart_event_count)
                self.assertEqual(sum(r.event_type == "remove_from_cart" for r in got), row.remove_from_cart_event_count)
                gaps = []
                by_id = expected_events.set_index("event_id")
                for event in got:
                    next_time = by_id.loc[event.event_id, "next_event_time_utc"]
                    bounded = next_time.tz_localize(None).to_pydatetime() if pd.notna(next_time) and next_time <= row.observation_time_utc else None
                    self.assertEqual(collected_utc(event.next_observed_event_time), bounded)
                    self.assertLessEqual(collected_utc(event.event_time), cutoff)
                    if event.event_type == "view" and bounded is not None:
                        gaps.append((bounded - collected_utc(event.event_time)).total_seconds() / 60)
                if gaps:
                    self.assertLess(abs(sum(gaps) / len(gaps) - row.mean_observed_view_dwell_minutes), 1e-9)
                else:
                    self.assertTrue(pd.isna(row.mean_observed_view_dwell_minutes))
        self.assertEqual(set(actual_obs), expected_keys)
        self.assertEqual(len(actual_prefix), len({(r.session_key, r.observation_interaction_count, r.event_id) for r in actual_prefix}))
        self.assertEqual(len(actual_audit), 9 * 7)
        for key, status in [(('tie', 2), 'interaction_tie_at_cutoff'),
                            (('tie', 3), 'eligible'), (('at', 2), 'purchase_at_or_before_cutoff'),
                            (('before', 2), 'purchase_at_or_before_cutoff'),
                            (('cart_only', 2), 'eligible'), (('short', 2), 'insufficient_interactions'),
                            (('empty_session', 2), 'insufficient_interactions'),
                            (('no_split', 2), 'no_valid_split'), (('duplicate_content', 2), 'eligible')]:
            self.assertEqual(actual_audit[key], status)
        self.assertFalse(any(key[0] == 'other_source' for key in actual_audit))

    def test_future_mutation_and_repartition_preserve_eligible_prefix(self):
        events, sessions, mapping = self.fixture()
        chosen = {event_id for event_id, session in mapping if session == "linear"}
        events = [row for row in events if row[0] in chosen]
        sessions = [row for row in sessions if row[0] == "linear"]
        mapping = [row for row in mapping if row[0] in chosen]
        prefix, _, _ = build_prefixes(*self.frames(events, sessions, mapping))
        before = {r.event_id: r.asDict() for r in prefix.filter(F.col("observation_interaction_count") == 2).collect()}
        changed = [row if row[2].minute <= 1 else (row[0], row[1], row[2], "remove_from_cart", "999", "99", row[6], row[7]) for row in events]
        frames = [frame.repartition(2) for frame in self.frames(changed, sessions, list(reversed(mapping)))]
        prefix, _, _ = build_prefixes(*frames)
        after = {r.event_id: r.asDict() for r in prefix.filter(F.col("observation_interaction_count") == 2).collect()}
        self.assertEqual(before, after)

    def test_empty_and_invalid_inputs(self):
        for frame in build_prefixes(*self.frames([], [], [])):
            self.assertEqual(frame.count(), 0)
        events, sessions, mapping = self.fixture()
        cases = [(events + [events[0]], sessions, mapping, "bị trùng"),
                 (events, sessions + [sessions[0]], mapping, "bị trùng"),
                 (events, sessions, mapping + [mapping[0]], "bị trùng"),
                 (events, sessions, [(events[0][0], "missing")], "tham chiếu"),
                 (events, sessions, [("missing", sessions[0][0])], "tham chiếu"),
                 (events, sessions, [(events[0][0], "other_source")], "khác nguồn")]
        for ev, se, ma, error in cases:
            with self.subTest(error=error):
                with self.assertRaisesRegex(ValueError, error):
                    build_prefixes(*self.frames(ev, se, ma))
        ev, se, ma = self.frames(events, sessions, mapping)
        with self.assertRaisesRegex(ValueError, "split"):
            build_prefixes(ev, se.drop("split"), ma)
        with self.assertRaisesRegex(ValueError, "split"):
            build_prefixes(ev, se.withColumn("split", F.lit("random")), ma)
        with self.assertRaisesRegex(ValueError, "session_start"):
            build_prefixes(ev, se.withColumn("session_start", F.col("session_start") + F.expr("INTERVAL 1 DAY")), ma)
        self.spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        try:
            with self.assertRaisesRegex(ValueError, "UTC"):
                build_prefixes(ev, se, ma)
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")


if __name__ == "__main__":
    unittest.main(verbosity=2)
