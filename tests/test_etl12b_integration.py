"""Offline control-flow tests: no Airflow, HDFS, Spark or production data."""
import unittest

from orchestration.discover_batch import select_route, same_route
from orchestration.validate_publish import pointer_action


def marker(day):
    k = "b_" + day[-2:] * 32
    return {"route": "feb_incremental_" + day[-2:], "mode": "incremental",
            "range": [day, day], "source_file_id": "a" * 64, "batches": {k: 7},
            "anchor": k, "records": 7}


D25, D26, D27 = "2020-02-25", "2020-02-26", "2020-02-27"
AUDIT = {"status": "PASS", "scope": "historical"}


class ControlTests(unittest.TestCase):
    def setup_route(self, day=D26, gate=D26, done=None, audit=AUDIT, ready=marker):
        done = {D25: marker(D25)} if done is None else done
        return select_route(day, gate, ready, done.get, lambda: audit)

    def test_hold_no_io(self):
        def never(*args):
            self.fail("HDFS must not be touched under HOLD")
        self.assertIsNone(select_route(D26, "HOLD", never, never, never))
        self.assertIsNone(select_route("HOLD", D26, never, never, never))

    def test_replay_and_invalid_release_rejected(self):
        for day, gate in [(D26, D27), (D25, D25), ("2020-02-28", "2020-02-28")]:
            with self.assertRaises(ValueError):
                self.setup_route(day, gate)

    def test_historical_audit_required(self):
        with self.assertRaises(RuntimeError):
            self.setup_route(audit=None)

    def test_one_route_identity(self):
        ctx = self.setup_route()
        self.assertEqual(ctx["marker"], marker(D26))
        self.assertEqual(ctx["previous_batches"], [marker(D25)["anchor"]])
        self.assertFalse(ctx["bronze_silver_done"])

    def test_preceding_required(self):
        with self.assertRaises(RuntimeError):
            self.setup_route(D27, D27)

    def test_27_after_26(self):
        ctx = self.setup_route(D27, D27, done={D25: marker(D25), D26: marker(D26)})
        self.assertEqual(ctx["marker"], marker(D27))
        self.assertEqual(ctx["previous_batches"], [marker(D26)["anchor"]])

    def test_resume_done_no_new_ingest(self):
        ctx = self.setup_route(done={D25: marker(D25), D26: marker(D26)})
        self.assertTrue(ctx["bronze_silver_done"])

    def test_done_conflict(self):
        with self.assertRaises(RuntimeError):
            self.setup_route(done={D25: marker(D25), D26: marker(D27)})

    def test_count_mismatch(self):
        def invalid(d):
            return marker(d) | {"records": 8}
        with self.assertRaises(ValueError):
            self.setup_route(ready=invalid)

    def test_context_mutation(self):
        ctx = self.setup_route()
        with self.assertRaises(RuntimeError):
            same_route(ctx, ctx | {"day": D27})
        with self.assertRaises(RuntimeError):
            same_route(ctx, None)
        self.assertTrue(same_route(ctx, ctx | {"bronze_silver_done": True})["bronze_silver_done"])

    def test_pointer_advance_only_predecessor(self):
        a, b, c = (marker(d)["anchor"] for d in (D25, D26, D27))
        self.assertEqual(pointer_action(a, b, [a]), "ADVANCE")
        self.assertEqual(pointer_action(b, b, [a]), "ALREADY_PUBLISHED")
        with self.assertRaises(RuntimeError):
            pointer_action(c, b, [a])

if __name__ == "__main__":
    unittest.main()
