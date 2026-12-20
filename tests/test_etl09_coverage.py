"""Metadata-only tests; no Spark or real dataset needed."""
import unittest
from datetime import date
from pipelines.silver_events.clean_events import coverage_prefix, combine_coverage

DAY1, DAY2, DAY3, DAY4 = [date(2019, 11, d) for d in range(1, 5)]


def stage():
    return {
        "range": ["2019-11-01", "2019-11-03"],
        "chunks": [
            {"batch_id": "a", "event_date": "2019-11-01"},
            {"batch_id": "b", "event_date": "2019-11-01"},
            {"batch_id": "c", "event_date": "2019-11-02"},
            {"batch_id": "d", "event_date": "2019-11-03"},
        ],
    }


class CoverageTests(unittest.TestCase):
    def test_one_chunk_not_whole_day(self):
        self.assertIsNone(coverage_prefix(stage(), {"a"}))

    def test_day_complete_exclusive_midnight(self):
        self.assertEqual(coverage_prefix(stage(), {"a", "b"}), (DAY1, DAY2))

    def test_gap_prevents_jump(self):
        self.assertEqual(coverage_prefix(stage(), {"a", "b", "d"}), (DAY1, DAY2))

    def test_entire_range_complete(self):
        self.assertEqual(coverage_prefix(stage(), {"a", "b", "c", "d"}), (DAY1, DAY4))

    def test_unbounded_fixture_cannot_certify_coverage(self):
        m = stage()
        m["range"] = [None, None]
        self.assertIsNone(coverage_prefix(m, {"a", "b", "c", "d"}))

    def test_unknown_chunk_must_finish(self):
        m = stage()
        m["chunks"].append({"batch_id": "u", "event_date": None})
        self.assertIsNone(coverage_prefix(m, {"a", "b"}))
        self.assertEqual(coverage_prefix(m, {"a", "b", "u"}), (DAY1, DAY2))

    def test_no_chunk_on_day_is_not_proof(self):
        m = stage()
        m["chunks"] = [x for x in m["chunks"] if x["batch_id"] != "c"]
        self.assertEqual(coverage_prefix(m, {"a", "b", "d"}), (DAY1, DAY2))

    def test_first_interval_historical_only(self):
        self.assertEqual(combine_coverage(None, (DAY1, DAY2), "historical"), (DAY1, DAY2))
        self.assertIsNone(combine_coverage(None, (DAY1, DAY2), "incremental"))

    def test_adjacent_advance_no_gap_or_regression(self):
        old = DAY1, DAY2
        self.assertEqual(combine_coverage(old, (DAY3, DAY4), "incremental"), old)
        self.assertEqual(combine_coverage(old, (DAY2, DAY3), "incremental"), (DAY1, DAY3))
        self.assertEqual(combine_coverage((DAY1, DAY3), old, "historical"), (DAY1, DAY3))
        self.assertEqual(combine_coverage(old, old, "historical"), old)


if __name__ == "__main__":
    unittest.main()
