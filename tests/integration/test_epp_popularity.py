"""Đối soát Spark với hàm Pandas thật trong notebook, chỉ trên fixture nhỏ."""

import ast
from datetime import datetime, timezone
import json
from pathlib import Path
import unittest

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession

from machine_learning.popularity import build_daily_popularity


def ts(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


class EPPPopularityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("epp-popularity-fixture")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        if cls.spark.version != "3.5.7":
            raise RuntimeError("Cần Spark 3.5.7 theo repo")
        notebook = Path(__file__).resolve().parents[2] / "machine_learning/notebooks/epp_cosmetics/01_sessionization.ipynb"
        namespace = {"pd": pd, "np": np, "TIME_COLUMN": "event_time"}
        for cell in json.loads(notebook.read_text())["cells"]:
            if cell.get("cell_type") != "code":
                continue
            source = "".join(cell["source"])
            if "def build_popularity_for_sessions(" not in source:
                continue
            for node in ast.parse(source).body:
                if isinstance(node, ast.FunctionDef) and node.name == "build_popularity_for_sessions":
                    exec(compile(ast.Module(body=[node], type_ignores=[]), str(notebook), "exec"), namespace)
        cls.oracle = staticmethod(namespace["build_popularity_for_sessions"])

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "spark"):
            cls.spark.stop()

    def events(self, rows, product_type="string"):
        return self.spark.createDataFrame(rows, f"event_id string, source_id string, event_time timestamp, event_type string, product_id {product_type}")

    def sessions(self, rows):
        return self.spark.createDataFrame(rows, "session_key string, source_id string, session_start timestamp")

    def mapping(self, rows):
        return self.spark.createDataFrame(rows, "event_id string, session_key string")

    def fixture(self):
        events = [
            ("h1", "cosmetics", ts("2019-10-01T10:00:00"), "view", "A"),
            ("h2", "cosmetics", ts("2019-10-01T11:00:00"), "view", "A"),
            ("h3", "cosmetics", ts("2019-10-01T12:00:00"), "view", "B"),
            ("h4", "cosmetics", ts("2019-10-01T13:00:00"), "view", None),
            ("h5", "cosmetics", ts("2019-10-01T14:00:00"), "view", "  "),
            ("outside", "cosmetics", ts("2019-09-30"), "view", "A"),
            ("cart", "cosmetics", ts("2019-10-03T23:59:00"), "cart", "A"),
            ("nextday", "cosmetics", ts("2019-10-04T00:01:00"), "view", "A"),
            ("new", "cosmetics", ts("2019-10-03T12:00:00"), "view", "C"),
            ("oh", "multi_category", ts("2019-10-01"), "view", "A"),
            ("ot", "multi_category", ts("2019-10-03"), "view", "A"),
        ]
        sessions = [("first", "cosmetics", ts("2019-10-01T10:00:00")),
                    ("cross", "cosmetics", ts("2019-10-03T23:59:00")),
                    ("new", "cosmetics", ts("2019-10-03T12:00:00")),
                    ("other", "multi_category", ts("2019-10-03"))]
        mapping = [("h1", "first"), ("cart", "cross"), ("nextday", "cross"),
                   ("new", "new"), ("ot", "other")]
        return events, sessions, mapping

    def scores(self, events, sessions, mapping):
        output = build_daily_popularity(self.events(events), self.sessions(sessions), self.mapping(mapping))
        rows = output.collect()
        result = {(r.source_id, r.product_id, r.session_start_day): r.popularity for r in rows}
        self.assertEqual(len(result), len(rows))
        return result

    def test_notebook_oracle_sparse_days_null_products_and_midnight(self):
        events, sessions, mapping = self.fixture()
        actual = self.scores(events, sessions, mapping)
        pdf = pd.DataFrame(events, columns=["event_id", "source_id", "event_time", "event_type", "product_id"])
        pdf["event_time"] = pd.to_datetime(pdf["event_time"], utc=True)
        history = pdf.loc[pdf.event_type.eq("view") & pdf.event_time.ge(pd.Timestamp("2019-10-01", tz="UTC"))
                          & pdf.event_time.lt(pd.Timestamp("2020-03-01", tz="UTC"))].copy()
        history["history_day"] = history.event_time.dt.floor("D")
        history["product_id"] = history.product_id.astype("string").replace(r"^\s*$", pd.NA, regex=True)
        products = history.groupby(["source_id", "product_id", "history_day"]).size().rename("view_count").reset_index()
        totals = history.groupby(["source_id", "history_day"]).size().rename("view_count").reset_index()
        mapped = pdf.merge(pd.DataFrame(mapping, columns=["event_id", "session_id"]), on="event_id")
        expected_frame = self.oracle(mapped, products, totals)
        expected = {(r.source_id, r.product_id, r.session_start_day.date()): r.popularity
                    for r in expected_frame.itertuples()}
        self.assertEqual(set(actual), set(expected))
        for key in expected:
            self.assertLess(abs(actual[key] - expected[key]), 1e-9)
        self.assertEqual(actual[("cosmetics", "A", ts("2019-10-03").date())], 2 / 5)
        self.assertEqual(actual[("cosmetics", "A", ts("2019-10-01").date())], 0)
        self.assertEqual(actual[("cosmetics", "C", ts("2019-10-03").date())], 0)
        self.assertEqual(actual[("multi_category", "A", ts("2019-10-03").date())], 1)

    def test_same_day_future_mutation_does_not_change_history(self):
        events, sessions, mapping = self.fixture()
        before = self.scores(events, sessions, mapping)
        changed = events + [("same_day", "cosmetics", ts("2019-10-03"), "view", "A"),
                            ("future", "cosmetics", ts("2019-10-06"), "view", "A")]
        self.assertEqual(before, self.scores(changed, sessions, mapping))

    def test_empty_input_and_silver_bigint(self):
        self.assertEqual(self.scores([], [], []), {})
        events = self.events([("v", "cosmetics", ts("2019-10-03"), "view", 123)], "bigint")
        output = build_daily_popularity(events, self.sessions([("s", "cosmetics", ts("2019-10-03"))]),
                                        self.mapping([("v", "s")]))
        self.assertEqual(output.schema["product_id"].dataType.simpleString(), "bigint")
        self.assertEqual(output.first().popularity, 0.0)

    def test_invalid_inputs_fail(self):
        events, sessions, mapping = self.fixture()
        cases = [
            (events + [events[0]], sessions, mapping, "bị trùng"),
            (events, sessions + [sessions[0]], mapping, "bị trùng"),
            (events, sessions, mapping + [mapping[0]], "bị trùng"),
            (events, sessions, [("missing", "first")], "tham chiếu"),
            (events, sessions, [("h1", "missing")], "tham chiếu"),
            (events, sessions, [("h1", "other")], "khác nguồn"),
        ]
        for ev, se, ma, error in cases:
            with self.subTest(error=error):
                with self.assertRaisesRegex(ValueError, error):
                    build_daily_popularity(self.events(ev), self.sessions(se), self.mapping(ma))
        with self.assertRaisesRegex(ValueError, "product_id"):
            build_daily_popularity(self.events(events).drop("product_id"), self.sessions(sessions), self.mapping(mapping))
        self.spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        try:
            with self.assertRaisesRegex(ValueError, "UTC"):
                build_daily_popularity(self.events(events), self.sessions(sessions), self.mapping(mapping))
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")


if __name__ == "__main__":
    unittest.main(verbosity=2)
