import sys,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"streaming"))
import replay_common as r
from common.bronze import RAW
from common.identity import event_id
CFG={"mode":"cluster","storage":{"root":"hdfs://cf-master:9000/lakehouse"},
     "kafka":{"topic":"clickflow.customer_events"}}

class ReplayTests(unittest.TestCase):
    def test_dev_isolated(self):
        s=r.scope(CFG,"dev_123")
        self.assertTrue(s["dev"])
        self.assertIn("/_etl1314_dev/dev_123/",s["target"])
        self.assertIn("/_etl1314_dev/dev_123/",s["checkpoint"])
        self.assertNotEqual(s["topic"],CFG["kafka"]["topic"])
    def test_fixture_stable_identity(self):
        rows=r.fixture_rows("dev_123")
        self.assertEqual(len(rows),6)
        for row in rows:
            self.assertEqual(set(row),set(RAW))
            self.assertEqual(row["event_id"],event_id(row["source_id"],row["source_file_id"],row["source_row_number"]))
        self.assertEqual(rows,r.fixture_rows("dev_123"))
        self.assertNotEqual(rows[0]["event_id"],r.fixture_rows("dev_456")[0]["event_id"])
    def test_duplicate_and_restart_expected(self):
        a=r.dev_messages("dev_123","first");b=r.dev_messages("dev_123","second")
        i={x["event_id"] for x in a};j={x["event_id"] for x in b}
        self.assertEqual((len(a),len(i),len(b),len(j-i),len(i|j)),(5,4,3,2,6))
    def test_no_production_when_gate_missing_or_hold(self):
        with tempfile.TemporaryDirectory() as tmp,patch.object(r,"ROOT",Path(tmp)):
            with patch.object(r,"read_json",side_effect=AssertionError("HDFS contacted")):
                with self.assertRaises(ValueError):r.scope(CFG,"feb_replay")
                (Path(tmp)/"runtime").mkdir()
                (Path(tmp)/"runtime/etl14_replay_release.txt").write_text("HOLD")
                with self.assertRaises(ValueError):r.scope(CFG,"feb_replay")
    def test_production_requires_audit(self):
        with tempfile.TemporaryDirectory() as tmp,patch.object(r,"ROOT",Path(tmp)):
            (Path(tmp)/"runtime").mkdir()
            (Path(tmp)/"runtime/etl14_replay_release.txt").write_text("RELEASE_FEB_REPLAY")
            with patch.object(r,"read_json",return_value={"status":"FAIL"}):
                with self.assertRaises(ValueError):r.scope(CFG,"feb_replay")
            with patch.object(r,"read_json",return_value={"status":"PASS","scope":"incremental"}):
                self.assertFalse(r.scope(CFG,"feb_replay")["dev"])
    def test_invalid_scope(self):
        for run in ("feb_incremental_26","dev_../../production","dev_","replay"):
            with self.assertRaises(ValueError):r.scope(CFG,run)
    def test_reserved_manifest_rejected_if_scope_wrong(self):
        with patch.object(r,"read_json",return_value={"route":"feb_replay","mode":"incremental"}):
            with self.assertRaises(ValueError):r.descriptors(CFG)

if __name__=="__main__":unittest.main()
