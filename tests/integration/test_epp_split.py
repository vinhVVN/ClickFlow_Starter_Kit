"""Fixture local cho chia tập EPP; không cần Delta/HDFS/catalog."""

from datetime import datetime, timezone
import unittest

from pyspark.sql import SparkSession
from machine_learning.session_split import assign_session_split


def ts(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


class EPPSplitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("epp-split-fixture")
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

    def sessions(self, rows):
        return self.spark.createDataFrame(rows, "session_key string, source_id string, session_start timestamp, session_end timestamp, is_finalized boolean, is_censored boolean")

    def progress(self, rows=None):
        if rows is None:
            rows = [("cosmetics", ts("2019-09-30"), ts("2020-03-02"))]
        return self.spark.createDataFrame(rows, "source_id string, coverage_start timestamp, complete_through timestamp")

    def row(self, key="s1", start="2019-10-02T12:00:00", end=None, source="cosmetics", finalized=True, censored=False):
        return (key, source, ts(start) if start else None,
                ts(end or start) if (end or start) else None, finalized, censored)

    def test_splits_boundaries_and_exclusions(self):
        rows = [self.row("train"), self.row("validation", "2020-01-01"),
                self.row("test", "2020-02-01"),
                self.row("before_boundary", "2019-12-31T23:29:59.999999"),
                self.row("boundary", "2019-12-31T23:30:00"),
                self.row("cross", "2019-12-31T23:59:00", "2020-01-01T00:01:00"),
                self.row("outside", "2019-09-30T12:00:00"),
                self.row("end", "2020-02-29T23:30:00"),
                self.row("open", finalized=False), self.row("censored", censored=True),
                self.row("unknown_flags", finalized=None, censored=None),
                self.row("invalid", end="2019-10-01"), self.row("null_time", start=None),
                self.row("other_source", source="multi_category")]
        output = assign_session_split(self.sessions(rows), self.progress()).collect()
        result = {r.session_key: r for r in output}
        self.assertEqual(len(result), len(rows))
        for key, split in [("train", "train"), ("validation", "validation"),
                           ("test", "test"), ("before_boundary", "train")]:
            self.assertEqual(result[key].split, split)
            self.assertIsNone(result[key].split_exclusion_reason)
        for key in ["boundary", "cross", "outside", "end"]:
            self.assertEqual(result[key].split_exclusion_reason, "outside_period_or_cross_boundary")
        for key in ["open", "censored", "unknown_flags"]:
            self.assertEqual(result[key].split_exclusion_reason, "not_finalized_or_censored")
        for key in ["invalid", "null_time"]:
            self.assertEqual(result[key].split_exclusion_reason, "invalid_session_time")
        self.assertEqual(result["other_source"].split_exclusion_reason, "unsupported_source")
        self.assertTrue(all(r.split is None for r in output if r.split_exclusion_reason))
        self.assertEqual(result["train"].label_available_time.minute, 30)

    def test_coverage_equality_missing_and_source_isolation(self):
        sessions = self.sessions([self.row(start="2019-10-01T00:30:00")])
        cases = [
            ([("cosmetics", ts("2019-10-01"), ts("2019-10-01T01:00:00"))], None),
            ([], "missing_coverage"),
            ([("multi_category", ts("2019-09-01"), ts("2020-04-01"))], "missing_coverage"),
            ([("cosmetics", None, ts("2020-04-01"))], "missing_coverage"),
            ([("cosmetics", ts("2019-10-01T00:00:00.000001"), ts("2020-04-01"))], "insufficient_coverage"),
            ([("cosmetics", ts("2019-10-01"), ts("2019-10-01T00:59:59.999999"))], "insufficient_coverage"),
            ([("cosmetics", ts("2020-04-01"), ts("2019-10-01"))], "insufficient_coverage"),
        ]
        for coverage, reason in cases:
            with self.subTest(reason=reason, coverage=coverage):
                result = assign_session_split(sessions, self.progress(coverage)).first()
                self.assertEqual(result.split_exclusion_reason, reason)
                self.assertEqual(result.split, "train" if reason is None else None)

    def test_invalid_inputs_fail_and_empty_inputs_work(self):
        one = self.sessions([self.row()])
        with self.assertRaisesRegex(ValueError, "bị trùng"):
            assign_session_split(self.sessions([self.row(), self.row()]), self.progress())
        with self.assertRaisesRegex(ValueError, "bị trùng"):
            assign_session_split(one, self.progress().union(self.progress()))
        with self.assertRaisesRegex(ValueError, "bị thiếu"):
            assign_session_split(self.sessions([self.row(key=None)]), self.progress())
        with self.assertRaisesRegex(ValueError, "session_end"):
            assign_session_split(one.drop("session_end"), self.progress())
        with self.assertRaisesRegex(ValueError, "TimestampType"):
            assign_session_split(one.withColumn("session_end", one.session_end.cast("string")), self.progress())
        self.assertEqual(assign_session_split(self.sessions([]), self.progress([])).count(), 0)
        self.spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        try:
            with self.assertRaisesRegex(ValueError, "UTC"):
                assign_session_split(one, self.progress())
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")


if __name__ == "__main__":
    unittest.main(verbosity=2)
