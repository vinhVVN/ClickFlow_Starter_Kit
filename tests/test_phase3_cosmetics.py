"""Pure Python tests for month splitting; no Airflow/Spark/HDFS required."""
import csv
import copy
import gzip
import json
import tempfile
import unittest
from pathlib import Path
from ingestion.stage_month import stage_month, route_calendar
from ingestion.stage_source import stage
from ingestion.manifest import verify
from ingestion.source_io import FIELDS

class StageMonthTest(unittest.TestCase):
    def fixture(self, path, first="2020-02"):
        import calendar
        from datetime import date
        y,m=map(int,first.split("-"))
        with path.open("w",newline="") as f:
            w=csv.writer(f);w.writerow(FIELDS)
            for d in range(1,calendar.monthrange(y,m)[1]+1):
                for j in range(3):
                    w.writerow([f"{date(y,m,d)} 00:00:0{j} UTC","view","1","2","a.b","brand","2.5","3","x"])
            w.writerow(["bad timestamp","view","1","2","a.b","brand","2.5","3","x"])
    def test_feb_split_matches_old_chunk_identity(self):
        plan=json.loads((Path(__file__).resolve().parents[1]/"configs/phase3_cosmetics.json").read_text())["months"][-1]
        with tempfile.TemporaryDirectory() as t:
            t=Path(t); raw=t/plan["file"];self.fixture(raw)
            out=t/"stage"
            inv=stage_month(plan,raw,out,"hdfs://cf-master:9000/lakehouse/source/cosmetics/"+raw.name,max_rows=2)
            self.assertEqual(inv["logical_records"],88)
            self.assertEqual(inv["route_records"],{"feb_history":73,"feb_incremental_25":3,
                 "feb_incremental_26":3,"feb_incremental_27":3,"feb_replay":6})
            seen=set()
            for r in plan["routes"]:
                folder=out/r["id"]
                info=verify(folder,max_rows=2)
                old=stage("cosmetics",raw,t/("old_"+r["id"]),max_rows=2,from_date=r["from"],to_date=r["to"],
                          mode=r["mode"],include_invalid_time=r["mode"]=="historical")
                manifest=json.loads((folder/"manifest.json").read_text())
                self.assertEqual([(x["batch_id"],x["chunk_checksum"]) for x in old["chunks"]],
                                 [(x["batch_id"],x["chunk_checksum"]) for x in manifest["chunks"]])
                for c in manifest["chunks"]:
                    with gzip.open(folder/c["chunk_file"],"rt") as f:
                        for line in f:
                            eid=json.loads(line)["event_id"];self.assertNotIn(eid,seen);seen.add(eid)
                self.assertEqual(info["selected_records"],inv["route_records"][r["id"]])
            self.assertEqual(len(seen),88)
            self.assertEqual(inv,stage_month(plan,raw,out,inv["source_uri"],max_rows=2))
            changed=copy.deepcopy(plan);changed["routes"][0]["to"]="2020-02-25"
            with self.assertRaises(ValueError):route_calendar(changed)
    def test_nov_legacy_and_invalid_are_not_staged_again(self):
        orig=json.loads((Path(__file__).resolve().parents[1]/"configs/phase3_cosmetics.json").read_text())["months"][1]
        p={k:v for k,v in orig.items() if k not in ("expected_sha256","expected_records","legacy_records")}
        p["legacy_records"]=4
        with tempfile.TemporaryDirectory() as t:
            t=Path(t);raw=t/p["file"];self.fixture(raw,"2019-11")
            inv=stage_month(p,raw,t/"stage","hdfs://cf-master:9000/lakehouse/source/cosmetics/"+raw.name,max_rows=2)
            self.assertEqual(inv["route_records"],{"nov_legacy":4,"nov_history":87})
            self.assertEqual(sum(inv["legacy_batches"].values()),4)
            self.assertFalse((t/"stage"/"nov_legacy").exists())
            self.assertEqual(verify(t/"stage"/"nov_history",max_rows=2)["selected_records"],87)
    def test_missing_day_and_outside_month_fail_without_ready_stage(self):
        month=json.loads((Path(__file__).resolve().parents[1]/"configs/phase3_cosmetics.json").read_text())["months"][0]
        with tempfile.TemporaryDirectory() as t:
            t=Path(t); raw=t/month["file"];self.fixture(raw,"2019-10")
            with raw.open("a") as f:f.write("2019-11-01 00:00:00 UTC,view,1,2,a.b,b,2.5,3,x\n")
            with self.assertRaises(ValueError):stage_month(month,raw,t/"stage","hdfs://x/source/file",max_rows=2)
            self.assertFalse((t/"stage").exists())
if __name__=="__main__":unittest.main()
