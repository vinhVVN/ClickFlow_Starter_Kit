"""Pure side-effect tests: no Spark/HDFS or cluster writes."""
import ast
from contextlib import redirect_stdout
from datetime import date
import io
import json
from pathlib import Path
from time import monotonic
import unittest

SOURCE=Path(__file__).resolve().parents[1]/"pipelines/silver_events/run_range.py"
TREE=ast.parse(SOURCE.read_text())
names={"merge_partitions_for","tuned_merge"}
fns=[n for n in TREE.body if isinstance(n,ast.FunctionDef) and n.name in names]
env={"date":date,"json":json,"monotonic":monotonic,
     "MERGE_FROM":date(2019,12,1),"MERGE_SHUFFLE_PARTITIONS":24,
     "EVENTS":"bronze.events","FACT":"silver.fact_events"}
exec(compile(ast.Module(body=fns,type_ignores=[]),str(SOURCE),"exec"),env)
select_partitions=env["merge_partitions_for"]
merge=env["tuned_merge"]

class Conf:
    def __init__(self): self.value="12"; self.sets=[]
    def get(self,key): assert key=="spark.sql.shuffle.partitions"; return self.value
    def set(self,key,value):
        assert key=="spark.sql.shuffle.partitions"
        self.sets.append(value)
        self.value=value

class FakeSpark:
    def __init__(self,fail=False):
        self.conf=Conf(); self.calls=[]; self.fail=fail
    def sql(self,sql):
        self.calls.append((sql,self.conf.value))
        if self.fail: raise RuntimeError("merge failed")

class Tests(unittest.TestCase):
    def test_routes(self):
        for lo,source,mode,want in [
            ("2019-10-01","cosmetics","historical",None),
            ("2019-11-02","cosmetics","historical",None),
            ("2019-12-01","cosmetics","historical",24),
            ("2020-02-25","cosmetics","incremental",24),
            ("2020-02-27","cosmetics","replay",None),
            ("2019-12-01","other","historical",None),
        ]:
            with self.subTest(lo=lo,source=source,mode=mode):
                self.assertEqual(select_partitions({"range":[lo,lo],"source_id":source,"mode":mode}),want)
    def check_write(self,table,keys,part,expected):
        s=FakeSpark()
        out=io.StringIO()
        with redirect_stdout(out): merge(s,table,"view",keys,part)
        cond=" AND ".join("t."+k+"=s."+k for k in keys)
        self.assertEqual(s.calls,[(f"MERGE INTO {table} t USING view s ON {cond} WHEN NOT MATCHED THEN INSERT *",expected)])
        self.assertEqual(s.conf.value,"12")
        self.assertEqual(s.conf.sets,["24","12"] if expected=="24" else [])
        logs=out.getvalue().splitlines()
        if part is None: self.assertEqual(logs,[])
        else:
            self.assertEqual(len(logs),2)
            self.assertEqual(json.loads(logs[1].split(" ",1)[1])["table"],table)
    def test_bronze(self): self.check_write("bronze.events",["event_id"],24,"24")
    def test_fact(self): self.check_write("silver.fact_events",["event_id"],24,"24")
    def test_metric(self): self.check_write("silver.dq_metrics",["batch_id","rule_name"],24,"12")
    def test_quarantine(self): self.check_write("silver.quarantine",["event_id"],24,"12")
    def test_old_route(self): self.check_write("bronze.events",["event_id"],None,"12")
    def test_failure_restores(self):
        s=FakeSpark(fail=True); out=io.StringIO()
        with redirect_stdout(out), self.assertRaises(RuntimeError):
            merge(s,"silver.fact_events","view",["event_id"],24)
        self.assertEqual(s.conf.value,"12")
        self.assertNotIn("FAST_MERGE_DONE",out.getvalue())
        self.assertEqual(len(s.calls),1) # no silent retry
    def test_existing_setting_restored(self):
        s=FakeSpark(); s.conf.value="16"
        with redirect_stdout(io.StringIO()): merge(s,"bronze.events","view",["event_id"],24)
        self.assertEqual(s.conf.sets,["24","16"])
        self.assertEqual(s.conf.value,"16")

if __name__=="__main__": unittest.main()
