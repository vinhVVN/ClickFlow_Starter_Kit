"""Control-plane tests: no Spark, Airflow or HDFS is contacted."""
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from orchestration import phase3_cosmetics as coord


class ReleaseGateTests(unittest.TestCase):
    def setUp(self):
        self.plan = coord.plan()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / "runtime").mkdir()
        self.gate = self.root / "runtime" / "etl10_release_through.txt"
        self.store = "hdfs://test/lakehouse"
        _, self.done, _, self.audit_dir = coord.paths(self.store)
        self.state = {self.audit_dir + "/historical.json": {"status": "PASS", "scope": "historical"}}
        self.routes = []
        self.audits = []
        self.output = io.StringIO()
        for target, replacement in [
            ("ROOT", self.root), ("exists", self.state.__contains__),
            ("read_json", self.state.__getitem__), ("run_route", self.record_run),
            ("audit", self.record_audit),
        ]:
            p = patch.object(coord, target, replacement)
            p.start()
            self.addCleanup(p.stop)

    def record_run(self, route, root):
        self.routes.append(route["id"])
        self.state[self.done + "/" + route["id"] + ".json"] = {}

    def record_audit(self, root, scope):
        self.audits.append(scope)
        self.state[self.audit_dir + "/" + scope + ".json"] = {"status": "PASS", "scope": scope}

    def approve(self, date):
        self.gate.write_text(date + "\n", encoding="utf-8")

    def tick(self):
        with contextlib.redirect_stdout(self.output):
            coord.next_incremental(self.plan, self.store)

    def test_missing_gate_no_hdfs_access(self):
        with patch.object(coord, "exists", side_effect=AssertionError("HDFS contacted")):
            self.tick()
        self.assertIn("INCREMENTAL_HOLD", self.output.getvalue())
        self.assertEqual(self.routes, [])

    def test_explicit_hold(self):
        for val in ["HOLD", ""]:
            self.approve(val)
            self.tick()
        self.assertEqual(self.routes, [])
        self.assertEqual(self.audits, [])

    def test_invalid_release_including_replay(self):
        for val in ["2020-02-28", "2020-02-29", "2020-02-24", "2020-2-25", "ALL"]:
            with self.subTest(val=val):
                self.approve(val)
                with self.assertRaises(ValueError):
                    self.tick()
        self.assertEqual(self.routes, [])

    def test_first_day_only(self):
        self.approve("2020-02-25")
        self.tick()
        self.tick()
        self.tick()
        self.assertEqual(self.routes, ["feb_incremental_25"])
        self.assertEqual(self.audits, [])
        self.assertIn("feb_incremental_26", self.output.getvalue())

    def test_resume_existing_done_and_progressive_release(self):
        self.state[self.done + "/feb_incremental_25.json"] = {}
        self.approve("2020-02-26")
        self.tick()
        self.tick()
        self.assertEqual(self.routes, ["feb_incremental_26"])
        self.assertEqual(self.audits, [])
        self.approve("2020-02-27")
        self.tick()
        self.tick()
        self.assertEqual(self.routes, ["feb_incremental_26", "feb_incremental_27"])
        self.assertEqual(self.audits, ["incremental"])
        self.assertIn("NO_NEW_INCREMENTAL_ROUTE", self.output.getvalue())

    def test_release_27_still_processes_one_day_per_tick(self):
        self.approve("2020-02-27")
        self.tick()
        self.assertEqual(self.routes, ["feb_incremental_25"])
        self.tick()
        self.assertEqual(self.routes, ["feb_incremental_25", "feb_incremental_26"])
        self.tick()
        self.assertEqual(self.routes, ["feb_incremental_25", "feb_incremental_26", "feb_incremental_27"])
        self.assertEqual(self.audits, ["incremental"])

    def test_missing_or_bad_historical_audit_blocks_processing(self):
        self.approve("2020-02-25")
        h = self.audit_dir + "/historical.json"
        del self.state[h]
        with self.assertRaises(RuntimeError):
            self.tick()
        self.state[h] = {"status": "FAIL", "scope": "historical"}
        with self.assertRaises(RuntimeError):
            self.tick()
        self.assertEqual(self.routes, [])

    def test_route_exception_does_not_unlock_next_day(self):
        self.approve("2020-02-27")
        with patch.object(coord, "run_route", side_effect=RuntimeError("job failed")):
            with self.assertRaises(RuntimeError):
                self.tick()
        self.tick()
        self.assertEqual(self.routes, ["feb_incremental_25"])

    def test_direct_run_command_cannot_bypass_hold(self):
        with patch.object(coord, "plan", return_value=self.plan), \
             patch.object(coord, "root_uri", return_value=self.store), \
             patch("sys.argv", ["phase3_cosmetics.py", "run", "feb_incremental_25"]):
            with self.assertRaisesRegex(RuntimeError, "controlled incremental"):
                coord.main()
        self.assertEqual(self.routes, [])


if __name__ == "__main__":
    unittest.main()
