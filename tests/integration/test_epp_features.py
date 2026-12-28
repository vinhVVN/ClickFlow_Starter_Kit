"""Fixture f14: so toàn bộ vector với các hàm thật của notebook Pandas."""

import ast
from datetime import datetime, timedelta
import json
from pathlib import Path
import unittest

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, functions as F

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS
from machine_learning.features import build_features
from machine_learning.popularity import build_daily_popularity
from machine_learning.prefix import build_prefixes


class EPPFeaturesTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("epp-f14-fixture")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        if cls.spark.version != "3.5.7":
            raise RuntimeError("Cần Spark 3.5.7 theo repo")
        path = Path(__file__).resolve().parents[2] / "machine_learning/notebooks/epp_cosmetics/01_sessionization.ipynb"
        namespace = {"pd": pd, "np": np, "TIME_COLUMN": "event_time_utc", "FEATURE_COLUMNS": list(FEATURE_COLUMNS)}
        names = {"prepare_feature_events", "build_features_at_t", "build_popularity_for_sessions"}
        for cell in json.loads(path.read_text())["cells"]:
            source = "".join(cell.get("source", []))
            if cell.get("cell_type") != "code" or not any(f"def {name}(" in source for name in names):
                continue
            for node in ast.parse(source).body:
                if isinstance(node, ast.FunctionDef) and node.name in names:
                    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)

        events, sessions, mapping = [], [], []
        def add(source, time, kind, product, category, session=None):
            index = len(events)
            event_id = f"f14-fixture-{index}"
            events.append((event_id, source, time, kind, product, category, "fixture.parquet", index))
            if session:
                mapping.append((event_id, session))

        history_time = datetime.fromisoformat("2019-10-01T12:00:00+00:00")
        for product in ["101", "101", "102", None]:
            add("cosmetics", history_time, "view", product, "10")
        # Dòng khác nguồn không được trộn vào popularity Cosmetics.
        add("multi_category", history_time, "view", "101", "10")
        specs = {
            "linear": ("2019-10-10T10:00:00+00:00", [
                (0, "view", "101", "10"), (15.000001, "cart", "102", "10"),
                (45.25, "view", "102", "20"), (60, "remove_from_cart", "101", "10"),
                (70, "view", None, "  "), (80, "view", "103", None),
                (90, "view", "101", "20"), (100, "cart", "101", "10"),
                (110, "view", "102", "20"), (120, "purchase", "101", "10")]),
            "zero_duration": ("2019-10-11T10:00:00+00:00", [(0, "view", "101", "10"), (0, "cart", "101", "10")]),
            "cart_only": ("2019-10-11T11:00:00+00:00", [(0, "cart", "101", "10"), (60, "remove_from_cart", "101", "10")]),
            "missing_ids": ("2019-10-11T12:00:00+00:00", [(0, "view", None, None), (30, "view", "  ", "")]),
            "midnight": ("2019-10-12T23:59:30+00:00", [(0, "view", "101", "10"), (60, "view", "102", "20")]),
            "sunday": ("2019-10-13T10:00:00+00:00", [(0, "cart", "101", "10"), (60, "view", "103", None)]),
            "monday": ("2019-10-14T10:00:00+00:00", [(0, "view", "101", "10"), (0.123456, "cart", "101", "10")]),
            "tie": ("2019-10-15T10:00:00+00:00", [(0, "view", "101", "10"), (1, "view", "102", "20"), (1, "cart", "101", "10"), (3, "view", "103", None)]),
        }
        for key, (start, steps) in specs.items():
            start = datetime.fromisoformat(start)
            sessions.append((key, "cosmetics", start, "train", 999))
            for seconds, kind, product, category in steps:
                add("cosmetics", start + timedelta(seconds=seconds), kind, product, category, key)
        ev = cls.spark.createDataFrame(events, "event_id string, source_id string, event_time timestamp, event_type string, product_id string, category_id string, source_file string, source_record_number long")
        se = cls.spark.createDataFrame(sessions, "session_key string, source_id string, session_start timestamp, split string, view_count long")
        ma = cls.spark.createDataFrame(mapping, "event_id string, session_key string")
        prefix, observations, _ = build_prefixes(ev, se, ma)
        popularity = build_daily_popularity(ev, se, ma)
        # Chỉ fixture nhỏ: materialize để các test lỗi không lặp lại toàn bộ lineage.
        cls.prefix, cls.observations, cls.popularity = [
            cls.spark.createDataFrame(frame.collect(), frame.schema) for frame in [prefix, observations, popularity]
        ]

        pdf = pd.DataFrame(events, columns=["event_id", "source_id", "event_time_utc", "event_type", "product_id", "category_id", "source_file", "source_record_number"])
        pdf["event_time_utc"] = pd.to_datetime(pdf.event_time_utc, utc=True)
        history = pdf.loc[pdf.event_type.eq("view")].copy()
        history["history_day"] = history.event_time_utc.dt.floor("D")
        history["product_id"] = history.product_id.astype("string").replace(r"^\s*$", pd.NA, regex=True)
        products = history.groupby(["source_id", "product_id", "history_day"]).size().rename("view_count").reset_index()
        totals = history.groupby(["source_id", "history_day"]).size().rename("view_count").reset_index()
        mapped = pdf.merge(pd.DataFrame(mapping, columns=["event_id", "session_id"]), on="event_id")
        pop = namespace["build_popularity_for_sessions"](mapped, products, totals)
        prepared = namespace["prepare_feature_events"](mapped, pop)
        summary = pd.DataFrame(sessions, columns=["session_id", "source_id", "session_start_time_utc", "dataset_split", "view_count"])
        first = mapped.loc[mapped.event_type.eq("purchase")].groupby("session_id").event_time_utc.min()
        summary["first_purchase_time_utc"] = pd.to_datetime(summary.session_id.map(first), utc=True)
        summary["purchase_label"] = summary.first_purchase_time_utc.notna().astype(int)
        # Notebook session summary không có view_count; cột này chỉ để thử chống
        # lấy nhầm thống kê toàn phiên khi nhận metadata Silver trong Spark.
        summary = summary.drop(columns="view_count")
        cls.expected = pd.concat([namespace["build_features_at_t"](prepared, summary, t)
                                  for t in OBSERVATION_WINDOWS], ignore_index=True)

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "spark"):
            cls.spark.stop()

    def test_all_f14_against_notebook(self):
        result = build_features(self.prefix, self.observations, self.popularity)
        self.assertEqual(result.columns[-14:], list(FEATURE_COLUMNS))
        self.assertEqual(len(result.columns), len(set(result.columns)))
        self.assertTrue(all(result.schema[c].dataType.simpleString() == "double" for c in FEATURE_COLUMNS))
        rows = result.collect()
        actual = {(r.session_key, r.observation_interaction_count): r.asDict() for r in rows}
        expected = {(r.session_id, r.observation_interaction_count): r for r in self.expected.itertuples()}
        self.assertEqual(len(rows), len(actual))
        self.assertEqual(set(actual), set(expected))
        for key, want in expected.items():
            for column in FEATURE_COLUMNS:
                with self.subTest(key=key, column=column):
                    value = getattr(want, column)
                    if pd.isna(value):
                        self.assertIsNone(actual[key][column])
                    else:
                        self.assertLess(abs(actual[key][column] - value), 1e-9)
        self.assertEqual({t for key, t in actual if key == "linear"}, set(OBSERVATION_WINDOWS))
        self.assertEqual(actual[("cart_only", 2)]["view_count"], 0)
        self.assertIsNone(actual[("cart_only", 2)]["max_product_popularity"])
        self.assertIsNone(actual[("missing_ids", 2)]["max_product_popularity"])
        self.assertEqual(actual[("missing_ids", 2)]["unique_viewed_product_count"], 0)
        self.assertEqual(actual[("zero_duration", 2)]["view_rate_per_minute"], 0)
        self.assertEqual(actual[("midnight", 2)]["session_start_hour_utc"], 23)
        self.assertEqual(actual[("sunday", 2)]["session_start_day_of_week"], 6)
        self.assertEqual(actual[("monday", 2)]["session_start_day_of_week"], 0)
        print(f"F14_ORACLE_PASS: {len(rows)} rows, 14 columns, all T=2..8, tolerance <1e-9")

    def test_missing_lookup_bigint_and_empty(self):
        prefix = self.prefix.filter(F.col("session_key") == "linear")
        obs = self.observations.filter(F.col("session_key") == "linear")
        prefix = prefix.withColumn("product_id", F.col("product_id").cast("bigint")).withColumn("category_id", F.col("category_id").cast("bigint"))
        pop = self.popularity.filter(F.col("product_id") != "101").withColumn("product_id", F.col("product_id").cast("bigint"))
        result = build_features(prefix, obs, pop).filter(F.col("observation_interaction_count") == 2).first()
        self.assertEqual(result.max_product_popularity, 0.0)
        self.assertEqual(result.min_product_popularity, 0.0)
        empty = build_features(self.prefix.filter("false"), self.observations.filter("false"), self.popularity.filter("false"))
        self.assertEqual(empty.count(), 0)
        self.assertEqual(empty.columns[-14:], list(FEATURE_COLUMNS))

    def test_invalid_input_is_rejected(self):
        prefix = self.prefix.filter((F.col("session_key") == "linear") & (F.col("observation_interaction_count") == 2))
        obs = self.observations.filter((F.col("session_key") == "linear") & (F.col("observation_interaction_count") == 2))
        cases = [
            (prefix, obs.union(obs), self.popularity, "observations: khóa bị trùng"),
            (prefix, obs, self.popularity.union(self.popularity), "popularity: khóa bị trùng"),
            (prefix.union(prefix), obs, self.popularity, "prefix_events: khóa bị trùng"),
            (prefix.filter(F.col("event_type") == "view"), obs, self.popularity, "thiếu/thừa"),
            (prefix.withColumn("event_time", F.col("observation_time") + F.expr("INTERVAL 1 SECOND")), obs, self.popularity, "ngoài prefix"),
            (prefix.withColumn("next_observed_event_time", F.lit(None).cast("timestamp")), obs, self.popularity, "timestamp kế tiếp"),
            (prefix, obs, self.popularity.withColumn("popularity", F.lit(float("nan"))), "số hữu hạn"),
        ]
        for p, o, pop, message in cases:
            with self.subTest(message=message):
                with self.assertRaisesRegex(ValueError, message):
                    build_features(p, o, pop)
        with self.assertRaisesRegex(ValueError, "category_id"):
            build_features(prefix.drop("category_id"), obs, self.popularity)


if __name__ == "__main__":
    unittest.main(verbosity=2)
