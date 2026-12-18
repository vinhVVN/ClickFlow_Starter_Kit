"""Stdlib checks for preparation; NOT Spark/Delta integration tests."""
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from common.bronze import validate_descriptor, IMMUTABLE, EVENT_FIELDS, MANIFEST_FIELDS
from ingestion.stage_source import stage
from scripts.prepare_bronze_batch import prepare

ROOT = Path(__file__).resolve().parents[1]

class ETL06PrepareTests(unittest.TestCase):
    def test_contract(self):
        contract = json.loads((ROOT / "contracts/tables.json").read_text(encoding="utf8"))["tables"]
        for name, expected in (("events", EVENT_FIELDS), ("ingestion_manifest", MANIFEST_FIELDS)):
            self.assertEqual([(x["name"], x["type"].lower()) for x in contract["bronze."+name]["columns"]], expected)

    def test_prepare_and_conflict(self):
        with tempfile.TemporaryDirectory() as tmp:
            stage_dir = Path(tmp)/"stage"
            m = stage("multi_category", ROOT/"tests/fixtures/multi.csv", stage_dir, max_rows=3)
            root="hdfs://clickflow-master:9000/clickflow"
            source=root+"/source/multi_category/fixture.csv"
            chunks=root+"/staging/multi_category/fixture"
            output=Path(tmp)/"registration"
            ds=prepare(stage_dir,3,root,source,chunks,output,expected_records=7)
            self.assertEqual(len(ds),3)
            self.assertEqual(sum(d["record_count"] for d in ds),7)
            self.assertEqual(ds,prepare(stage_dir,3,root,source,chunks,output))
            self.assertEqual(set(ds[0]),set(IMMUTABLE)|{"chunk_bytes","manifest_sha256"})
            self.assertEqual(ds[0]["raw_bytes"],m["raw_bytes"])
            with self.assertRaises(ValueError):
                prepare(stage_dir,3,root,source+"2",chunks,output)
            with self.assertRaises(ValueError):
                validate_descriptor({**ds[0],"chunk_uri":"file:///tmp/evil.jsonl.gz"},root)
            with self.assertRaises(ValueError):
                validate_descriptor({**ds[0],"chunk_checksum":"wrong"},root)
            with self.assertRaises(ValueError):
                validate_descriptor({**ds[0],"record_count":50001},root)
            target=stage_dir/m["chunks"][0]["chunk_file"]
            with target.open("ab") as f:f.write(b"corrupt")
            # Manifest verification refuses changed staging.
            with self.assertRaises((ValueError, RuntimeError)):
                prepare(stage_dir,3,root,source,chunks,output)

    def test_invalid_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            out=Path(tmp)/"stage"
            m=stage("multi_category",ROOT/"tests/fixtures/invalid.csv",out,max_rows=3)
            root=Path(tmp).resolve().as_uri()
            ds=prepare(out,3,root,root+"/source/invalid.csv",root+"/staging/invalid",Path(tmp)/"reg")
            self.assertEqual(len(ds),3)
            self.assertEqual(sum(d["record_count"] for d in ds),6)
            self.assertTrue(any(d["event_date"] is None for d in ds))

if __name__ == "__main__":
    unittest.main()
