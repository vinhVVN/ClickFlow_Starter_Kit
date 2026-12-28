"""Offline tests; mocks replace all HDFS, Kafka and Spark effects."""
import io
from contextlib import redirect_stdout
import sys
import tempfile
import types
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from orchestration import discover_batch as d
from orchestration import replay_route as r
from common.bronze import IMMUTABLE
from test_etl12b_integration import marker, D25, D26, D27

BID = "b_" + "f" * 64
MARKER = {"route": "feb_replay", "mode": "replay", "range": list(d.REPLAY_DAYS),
          "source_file_id": "a"*64, "anchor": BID, "batches": {BID: d.REPLAY_COUNT},
          "records": d.REPLAY_COUNT}
CFG = {"mode": "cluster", "storage": {"root": "hdfs://cf-master:9000/lakehouse"},
       "kafka": {"topic": "clickflow.customer_events"}}
SCOPE = r.expected_scope(CFG)
ACK = {"scope": "feb_replay", "phase": "all", "topic": SCOPE["topic"],
       "sent": d.REPLAY_COUNT, "acked": d.REPLAY_COUNT,
       "offset_ranges_inclusive": {"0": [0, d.REPLAY_COUNT-1]}}
BRONZE = {**SCOPE, "before": 0, "input": d.REPLAY_COUNT, "inserted": d.REPLAY_COUNT,
          "after": d.REPLAY_COUNT, "unique": d.REPLAY_COUNT, "expected_total": d.REPLAY_COUNT,
          "manifest_committed": True, "spark_app_id": "application_test"}
SILVER = {"range": list(d.REPLAY_DAYS), "input": d.REPLAY_COUNT, "valid": d.REPLAY_COUNT,
          "rejected": 0, "fact_inserted": d.REPLAY_COUNT,
          "coverage": ["2019-10-01", "2020-03-01"], "spark_app_id": "application_test"}
BASE = CFG["storage"]["root"] + "/staging/_phase3_cosmetics_v2"


class ReplayControlTests(unittest.TestCase):
    def select(self, gate=d.REPLAY_RELEASE, prior=None, audit=None, replay=MARKER):
        ready = {x: marker(x) for x in d.DAYS} | {d.REPLAY: replay}
        done = {x: marker(x) for x in d.DAYS} if prior is None else prior
        return d.select_replay(gate, ready.__getitem__, done.get,
                               audit or (lambda s: {"status": "PASS", "scope": s}))

    def test_hold_no_io(self):
        def never(*a):
            self.fail("HDFS touched under HOLD")
        for gate in ("HOLD", ""):
            self.assertIsNone(d.select_replay(gate, never, never, never))
        with self.assertRaises(ValueError):
            d.select_replay("2020-02-29", never, never, never)

    def test_missing_local_gate_no_import_or_hdfs(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(d, "ROOT", Path(tmp)):
            self.assertIsNone(d.load_context(d.REPLAY))

    def test_two_audits_required(self):
        for bad in ("historical", "incremental"):
            with self.assertRaises(RuntimeError):
                self.select(audit=lambda s: {"scope": s, "status": "FAIL" if s == bad else "PASS"})

    def test_each_incremental_day_required(self):
        for missing in d.DAYS:
            with self.assertRaises(RuntimeError):
                self.select(prior={x: marker(x) for x in d.DAYS if x != missing})

    def test_only_exact_reservation_allowed(self):
        for bad in ({"records": 1}, {"range": [D27, "2020-02-29"]}, {"mode": "incremental"},
                    {"anchor": "unknown"}, {"batches": {BID: d.REPLAY_COUNT-1}}):
            with self.assertRaises(ValueError):
                self.select(replay=MARKER | bad)
        good = self.select()
        self.assertEqual(good["marker"], MARKER)
        self.assertEqual(good["previous_batches"], [marker(D27)["anchor"]])

    def test_done_marker_must_match(self):
        prior = {x: marker(x) for x in d.DAYS}
        with self.assertRaises(RuntimeError):
            self.select(prior=prior | {d.REPLAY: MARKER | {"records": 1}})
        self.assertTrue(self.select(prior=prior | {d.REPLAY: MARKER})["bronze_silver_done"])

    def test_ack_guard(self):
        self.assertEqual(r.check_ack(ACK, SCOPE), ACK)
        for bad in ({"acked": 1}, {"topic": "dev"}, {"phase": "first"}, {"offset_ranges_inclusive": {"0": [0, 5]}}):
            with self.assertRaises(RuntimeError):
                r.check_ack(ACK | bad, SCOPE)

    def test_bronze_guard(self):
        self.assertEqual(r.check_bronze(BRONZE, SCOPE), BRONZE)
        for bad in ({"manifest_committed": False}, {"checkpoint": "dev"}, {"unique": 1}, {"before": 1}):
            with self.assertRaises(RuntimeError):
                r.check_bronze(BRONZE | bad, SCOPE)
        self.assertEqual(r.check_bronze(BRONZE | {"input": 0, "inserted": 0, "before": d.REPLAY_COUNT}, SCOPE)["inserted"], 0)

    def test_silver_guard(self):
        self.assertEqual(r.check_silver(SILVER, MARKER), SILVER)
        for bad in ({"valid": 0}, {"coverage": ["2019-10-01", "2020-02-28"]}, {"range": [D27, D27]}):
            with self.assertRaises(RuntimeError):
                r.check_silver(SILVER | bad, MARKER)

    def test_pending_only_durable_bronze(self):
        desc = dict.fromkeys(IMMUTABLE, "test")
        desc.update(batch_id=BID, event_date="2020-02-28")
        row = desc | {"event_date": date(2020, 2, 28)}
        for state in ("PREPARED", "FAILED"):
            with self.assertRaises(RuntimeError):
                r.pending_batches([desc], [row | {"status": state}])
        self.assertEqual(r.pending_batches([desc], [row | {"status": "BRONZE_READY"}]), [desc])
        for state in ("SILVER_READY", "PUBLISHED"):
            self.assertEqual(r.pending_batches([desc], [row | {"status": state}]), [])
        with self.assertRaises(RuntimeError):
            r.pending_batches([desc], [])

    def test_exit_zero_without_pass_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(r, "ROOT", Path(tmp)), redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                r.run_report([sys.executable, "-c", "print('ETL14_RESULT {}')"],
                             "ETL14_RESULT", "ETL14_PASS")

    def test_nonzero_with_pass_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(r, "ROOT", Path(tmp)), redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                r.run_report([sys.executable, "-c", "print('ETL14_RESULT {}');print('ETL14_PASS');raise SystemExit(1)"],
                             "ETL14_RESULT", "ETL14_PASS")

    def test_receipts_and_resume_no_resend(self):
        ctx = self.select()
        fake = types.ModuleType("orchestration.phase3_cosmetics")
        store = {}
        fake.root_uri = lambda: CFG["storage"]["root"]
        fake.paths = lambda root: (BASE+"/ready", BASE+"/done", BASE+"/inventory", BASE+"/audit")
        fake.exists = store.__contains__
        fake.read_json = store.__getitem__
        def write(obj, path):
            self.assertTrue(path not in store or store[path] == obj)
            store[path] = obj
        fake.put_json_immutable = write
        def context(day, require_done=False):
            actual = ctx | {"bronze_silver_done": BASE+"/done/feb_replay.json" in store}
            if require_done:
                self.assertTrue(actual["bronze_silver_done"])
            return actual
        calls = []
        def report(cmd, tag, passed=None, env=None):
            calls.append(tag)
            return {"REPLAY_PREFLIGHT_RESULT": {"anchor": BID, "coverage": "2020-02-28"},
                    "ETL13_ACK": ACK, "ETL14_RESULT": BRONZE,
                    "REPLAY_SILVER_RESULT": SILVER}[tag]
        with patch.dict(sys.modules, {"orchestration.phase3_cosmetics": fake}), \
             patch("common.config_loader.load_config", return_value=CFG), \
             patch.object(r, "load_context", side_effect=context), patch.object(r, "run_report", side_effect=report), \
             redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                r.run_replay("consume", ctx, ctx)  # no ACK
            r.run_replay("produce", ctx, ctx)
            r.run_replay("produce", ctx, ctx)  # no resend
            with self.assertRaises(RuntimeError):
                r.run_replay("replay_silver", ctx, ctx)  # no Bronze
            r.run_replay("consume", ctx, ctx)
            r.run_replay("consume", ctx, ctx)  # no second consumer
            r.run_replay("replay_silver", ctx, ctx)
            r.run_replay("replay_silver", ctx, context(d.REPLAY))  # no new Spark job
        self.assertEqual(calls, ["REPLAY_PREFLIGHT_RESULT", "ETL13_ACK", "ETL14_RESULT", "REPLAY_SILVER_RESULT"])
        self.assertEqual(store[BASE+"/done/feb_replay.json"], MARKER)


if __name__ == "__main__":
    unittest.main()
