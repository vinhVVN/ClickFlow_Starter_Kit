"""Read-only tests of scheduling and reconciliation (no Hadoop/Spark required)."""
import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"pipelines/silver_events"))
from resume_v3_state import make_schedule, matched_counts, exact_stats_ok

READY={"SILVER_READY","PUBLISHED"}

class ResumeTests(unittest.TestCase):
    def setUp(self):
        self.ds=[{"batch_id":str(i),"record_count":i+1} for i in range(97)]
    def test_october(self):
        old={str(i):{"status":"SILVER_READY"} for i in range(24)}
        old.update({str(i):{"status":"BRONZE_READY"} for i in range(24,36)})
        old.update({"36":{"status":"PREPARED"},"37":{"status":"FAILED"}})
        skipped,groups=make_schedule(self.ds,old,READY,12)
        self.assertEqual(len(skipped),24)
        self.assertEqual(groups[0][0],"bronze-ready")
        self.assertEqual(len(groups[0][1]),12)
        self.assertEqual(groups[1][0],"strict-retry")
        self.assertEqual(len(groups[1][1]),2)
        self.assertEqual(sum(len(g) for _,g in groups),73)
        ids=[d["batch_id"] for _,g in groups for d in g]
        self.assertEqual(set(ids),{str(i) for i in range(24,97)})
        self.assertEqual(len(ids),len(set(ids)))
        self.assertTrue(all(len(g)<=12 for _,g in groups))
    def test_all_committed(self):
        old={d["batch_id"]:{"status":"PUBLISHED"} for d in self.ds}
        skipped,groups=make_schedule(self.ds,old,READY,12)
        self.assertEqual(skipped,self.ds)
        self.assertEqual(groups,[])
    def test_fresh(self):
        skip,groups=make_schedule(self.ds,{},READY,12)
        self.assertEqual(skip,[])
        self.assertEqual(len(groups),9)
        self.assertTrue(all(p=="fresh" for p,_ in groups))
        self.assertEqual(len(groups[-1][1]),1)
    def test_mixed_order(self):
        ds=self.ds[:4]
        old={"1":{"status":"BRONZE_READY"},"3":{"status":"PREPARED"}}
        _,groups=make_schedule(ds,old,READY,12)
        self.assertEqual([(p,[d["batch_id"] for d in g]) for p,g in groups],
                         [("bronze-ready",["1"]),("strict-retry",["3"]),("fresh",["0","2"])])
    def test_reject_invalid_schedule(self):
        for ds,old,n in [(self.ds+ [self.ds[0]],{},12),(self.ds,{"outside":{}},12),
                         (self.ds,{},0),(self.ds,{},13)]:
            with self.assertRaises(ValueError):make_schedule(ds,old,READY,n)
    def test_recovery_counts(self):
        self.assertEqual(matched_counts([("a",5,3,0),("b",2,0,0)],
                         {"a":5,"b":2,"c":0},{"a":3}),{"a":3})
    def test_reject_bad_matches(self):
        for rows,prior in [([("a",6,4,0)],{"a":4}),([("a",5,3,1)],{"a":3}),
                           ([("a",5,3,0)],{"a":4}),([("a",5,3,0)],{"a":3,"b":1}),
                           ([("a",5,3,0),("a",5,3,0)],{"a":3}),([],{}),
                           ([("a",5,6,0)],{"a":6})]:
            with self.assertRaises(ValueError): matched_counts(rows,{"a":5},prior)
    def test_exact_stats(self):
        self.assertTrue(exact_stats_ok([(("fact","a"),5,0)],{("fact","a"):5,("q","a"):0}))
        self.assertTrue(exact_stats_ok([],{"q":0}))
        for rows in [[("a",6,0)],[("a",5,1)],[("a",5,0),("a",5,0)],
                     [("a",5,0),("extra",1,0)],[]]:
            self.assertFalse(exact_stats_ok(rows,{"a":5}))

if __name__=="__main__":unittest.main()
