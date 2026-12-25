"""Fixture label EPP: oracle notebook, no leakage, coverage và mapping."""

import ast
from datetime import datetime, timedelta
import json
from pathlib import Path
import unittest

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS
from machine_learning.labels import attach_purchase_labels


def utc(value):
    return datetime.fromisoformat(value + "+00:00")


class EPPLabelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("epp-label-fixture")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        if cls.spark.version != "3.5.7":
            raise RuntimeError("Cần Spark 3.5.7 theo repo")
        path = Path(__file__).resolve().parents[2] / "machine_learning/notebooks/epp_cosmetics/01_sessionization.ipynb"
        namespace = {
            "pd": pd, "TIME_COLUMN": "event_time_utc", "SESSION_TIMEOUT": pd.Timedelta(minutes=30),
            "TRAIN_START": pd.Timestamp("2019-10-01", tz="UTC"),
            "VALIDATION_START": pd.Timestamp("2020-01-01", tz="UTC"),
            "TEST_START": pd.Timestamp("2020-02-01", tz="UTC"),
            "DATA_END": pd.Timestamp("2020-03-01", tz="UTC"),
        }
        for cell in json.loads(path.read_text())["cells"]:
            source = "".join(cell.get("source", []))
            if cell.get("cell_type") != "code" or "def assign_time_split(" not in source:
                continue
            for node in ast.parse(source).body:
                if isinstance(node, ast.FunctionDef) and node.name == "assign_time_split":
                    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
        cls.oracle = staticmethod(namespace["assign_time_split"])

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "spark"):
            cls.spark.stop()

    def fixture(self, selected=None):
        specs = {
            "yes": ("2019-10-10T10:00:00", True, True, False, "train"),
            "no": ("2019-10-10T10:00:00", False, True, False, "train"),
            "open": ("2019-10-10T10:00:00", True, False, False, "train"),
            "censored": ("2019-10-10T10:00:00", False, True, True, "train"),
            "unknown_flags": ("2019-10-10T10:00:00", True, None, None, "train"),
            "cross": ("2019-12-31T23:25:00", False, True, False, "train"),
            "val": ("2020-01-02T10:00:00", True, True, False, "validation"),
            "test": ("2020-02-02T10:00:00", False, True, False, "test"),
        }
        features, events, sessions, mapping = [], [], [], []
        for key, (time, buyer, finalized, censored, split) in specs.items():
            if selected and key not in selected:
                continue
            start = utc(time)
            count = 11 if buyer else 9
            end = start + timedelta(minutes=count - 1)
            sessions.append((key, "cosmetics", start, end, finalized, censored, count))
            for i in range(count):
                event_id = f"fixture-{key}-{i}"
                events.append((event_id, "cosmetics", start + timedelta(minutes=i), "purchase" if i >= 9 else "view"))
                mapping.append((event_id, key))
            for t in OBSERVATION_WINDOWS:
                vector = dict(zip(FEATURE_COLUMNS, [
                    float(t), 1., float(t - 1), t / (t - 1), None, None, 1., 1.,
                    float(start.hour), float(start.weekday()), float(start.weekday() >= 5),
                    float(start.timetuple().tm_yday), 0., 0.,
                ]))
                features.append(dict(session_key=key, source_id="cosmetics", session_start=start,
                                     session_end=end, observation_time=start + timedelta(minutes=t - 1),
                                     observation_interaction_count=t, split=split, **vector))
        feature_schema = "session_key string, source_id string, session_start timestamp, session_end timestamp, observation_time timestamp, observation_interaction_count int, split string, " + ", ".join(f"{c} double" for c in FEATURE_COLUMNS)
        return (
            self.spark.createDataFrame(features, feature_schema),
            self.spark.createDataFrame(events, "event_id string, source_id string, event_time timestamp, event_type string"),
            self.spark.createDataFrame(sessions, "session_key string, source_id string, session_start timestamp, session_end timestamp, is_finalized boolean, is_censored boolean, event_count long"),
            self.progress(),
            self.spark.createDataFrame(mapping, "event_id string, session_key string"),
        )

    def progress(self, rows=None):
        if rows is None:
            rows = [("cosmetics", utc("2019-09-30T00:00:00"), utc("2020-03-02T00:00:00"))]
        return self.spark.createDataFrame(rows, "source_id string, coverage_start timestamp, complete_through timestamp")

    def as_dict(self, frame):
        rows = frame.collect()
        result = {(r.session_key, r.observation_interaction_count): r.asDict() for r in rows}
        self.assertEqual(len(result), len(rows))
        return result

    def test_labels_notebook_oracle_vectors_and_retry(self):
        f, e, s, p, m = self.fixture()
        result = attach_purchase_labels(f, e, s, p, m)
        actual, before = self.as_dict(result), self.as_dict(f)
        self.assertEqual(result.schema["label"].dataType.simpleString(), "int")
        self.assertEqual(result.columns, f.columns + ["label", "label_exclusion_reason"])
        self.assertEqual(set(actual), set(before))
        for key, row in actual.items():
            self.assertEqual({c: row[c] for c in f.columns}, before[key])
            name = key[0]
            expected = 1 if name in {"yes", "val"} else 0 if name in {"no", "test"} else None
            self.assertEqual(row["label"], expected)
            if name in {"open", "censored", "unknown_flags"}:
                self.assertEqual(row["label_exclusion_reason"], "not_finalized_or_censored")
            elif name == "cross":
                self.assertEqual(row["label_exclusion_reason"], "outside_period_or_cross_boundary")
            else:
                self.assertIsNone(row["label_exclusion_reason"])

        # Pandas oracle: chỉ so các phiên finalized, uncensored, đủ coverage.
        names = ["yes", "no", "val", "test", "cross"]
        # Chỉ collect fixture nhỏ; chuỗi UTC tránh lỗi adapter timestamp
        # giữa PySpark 3.5 và Pandas local, không đổi logic notebook.
        timestamp_format = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
        ps_rows = s.filter(F.col("session_key").isin(names)).select(
            F.col("session_key").alias("session_id"),
            F.date_format("session_start", timestamp_format).alias("session_start_time_utc"),
            F.date_format("session_end", timestamp_format).alias("session_end_time_utc")).collect()
        pe_rows = e.join(m, "event_id").filter(F.col("session_key").isin(names)).select(
            F.col("session_key").alias("session_id"),
            F.date_format("event_time", timestamp_format).alias("event_time_utc"), "event_type").collect()
        ps = pd.DataFrame([r.asDict() for r in ps_rows])
        pe = pd.DataFrame([r.asDict() for r in pe_rows])
        for column in ["session_start_time_utc", "session_end_time_utc"]:
            ps[column] = pd.to_datetime(ps[column], utc=True)
        pe["event_time_utc"] = pd.to_datetime(pe.event_time_utc, utc=True)
        oracle = self.oracle(ps, pe).set_index("session_id")
        for key, row in actual.items():
            if key[0] in names:
                value = oracle.loc[key[0], "purchase_label"]
                self.assertEqual(row["label"], None if pd.isna(value) else int(value))
        # Materialize fixture nhỏ trước khi thử tính lại nhãn, tránh lặp lineage.
        cached_fixture = self.spark.createDataFrame(result.collect(), result.schema)
        self.assertEqual(actual, self.as_dict(attach_purchase_labels(cached_fixture, e, s, p, m)))
        print(f"LABEL_ORACLE_PASS: {len(actual)} feature rows, T=2..8; f14/metadata unchanged; rerun identical")

    def test_coverage_microsecond_boundaries_and_incomplete_mapping(self):
        f, e, s, _, m = self.fixture({"yes"})
        left, right = utc("2019-10-10T09:30:00"), utc("2019-10-10T10:40:00")
        cases = [([], "missing_coverage"),
                 ([("cosmetics", left, right)], None),
                 ([("cosmetics", left + timedelta(microseconds=1), right)], "insufficient_coverage"),
                 ([("cosmetics", left, right - timedelta(microseconds=1))], "insufficient_coverage")]
        for coverage, reason in cases:
            with self.subTest(reason=reason, coverage=coverage):
                rows = attach_purchase_labels(f, e, s, self.progress(coverage), m).collect()
                self.assertTrue(all(r.label == (1 if reason is None else None) for r in rows))
                self.assertTrue(all(r.label_exclusion_reason == reason for r in rows))
        for mapping in [m.filter("false"), m.filter(F.col("event_id") != "fixture-yes-5")]:
            rows = attach_purchase_labels(f, e, s, self.progress(), mapping).collect()
            self.assertTrue(all(r.label is None and r.label_exclusion_reason == "incomplete_session_events" for r in rows))

    def test_future_purchase_change_and_source_isolation(self):
        f, e, s, p, m = self.fixture({"yes"})
        changed = e.withColumn("event_type", F.when(F.col("event_type") == "purchase", "view").otherwise(F.col("event_type")))
        # Purchase cùng khoảng thời gian nhưng thuộc nguồn/phiên khác không được nối vào.
        other_e = self.spark.createDataFrame([("other-event", "multi_category", utc("2019-10-10T10:09:00"), "purchase")], e.schema)
        other_s = self.spark.createDataFrame([("other", "multi_category", utc("2019-10-10T10:09:00"), utc("2019-10-10T10:09:00"), True, False, 1)], s.schema)
        other_m = self.spark.createDataFrame([("other-event", "other")], m.schema)
        result = attach_purchase_labels(f, changed.union(other_e), s.union(other_s), p, m.union(other_m))
        rows, before = self.as_dict(result), self.as_dict(f)
        for key, row in rows.items():
            self.assertEqual(row["label"], 0)
            self.assertEqual({c: row[c] for c in f.columns}, before[key])

    def test_missing_session_stale_split_and_empty(self):
        f, e, s, p, m = self.fixture({"no"})
        result = attach_purchase_labels(f, e, s.filter("false"), p, m.filter("false"))
        self.assertTrue(all(r.label is None and r.label_exclusion_reason == "missing_session" for r in result.collect()))
        stale = attach_purchase_labels(f.withColumn("split", F.lit("test")), e, s, p, m)
        self.assertTrue(all(r.label is None and r.label_exclusion_reason == "split_not_current" for r in stale.collect()))
        empty = attach_purchase_labels(*(frame.filter("false") for frame in [f, e, s, p, m]))
        self.assertEqual(empty.count(), 0)

    def test_invalid_keys_mapping_and_purchase_cutoff(self):
        f, e, s, p, m = self.fixture({"yes"})
        f = f.filter(F.col("observation_interaction_count") == 2)
        cases = [
            ([f.union(f), e, s, p, m], "features: khóa bị trùng"),
            ([f, e.union(e), s, p, m], "events: khóa event_id bị trùng"),
            ([f, e, s.union(s), p, m], "sessions: khóa session_key bị trùng"),
            ([f, e, s, p.union(p), m], "progress: khóa source_id bị trùng"),
            ([f, e, s, p, m.union(m)], "event_sessions: khóa event_id bị trùng"),
            ([f, e, s, p, m.withColumn("session_key", F.lit("missing"))], "tham chiếu"),
            ([f, e, s, p, m.withColumn("event_id", F.concat(F.lit("missing-"), F.col("event_id")))], "tham chiếu"),
            ([f, e, s.withColumn("source_id", F.lit("multi_category")), p, m], "khác nguồn"),
            ([f, e, s.withColumn("session_end", F.col("session_end") + F.expr("INTERVAL 1 MINUTE")), p, m], "không còn khớp"),
        ]
        for frames, error in cases:
            with self.subTest(error=error):
                with self.assertRaisesRegex(ValueError, error):
                    attach_purchase_labels(*frames)
        for time in ["2019-10-10T10:00:00", "2019-10-10T10:01:00"]:
            purchase_at = e.withColumn("event_time", F.when(F.col("event_id") == "fixture-yes-9", F.lit(utc(time))).otherwise(F.col("event_time")))
            with self.assertRaisesRegex(ValueError, "purchase trước/tại cutoff"):
                attach_purchase_labels(f, purchase_at, s, p, m)
        with self.assertRaisesRegex(ValueError, "event_count"):
            attach_purchase_labels(f, e, s.drop("event_count"), p, m)
        self.spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        try:
            with self.assertRaisesRegex(ValueError, "UTC"):
                attach_purchase_labels(f, e, s, p, m)
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")


if __name__ == "__main__":
    unittest.main(verbosity=2)
