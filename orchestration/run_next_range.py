"""Execute the earliest ready range, without manual batch-ID entry.
HDFS readiness/done marker is a queue, not the Delta manifest or Gold publish pointer.
Run only on TV2's configured submit host. Airflow and manual use the same lock.
"""
import fcntl, json, re, subprocess, sys
from pathlib import Path
from common.config_loader import load_config

ROOT=Path(__file__).resolve().parents[1]

def hdfs(*args):
    return subprocess.check_output(["hdfs","dfs",*args],text=True)

def main():
    root=load_config(ROOT/"configs/cluster.yaml")["storage"]["root"].rstrip("/")
    ready=root+"/staging/_ready_ranges"
    done=root+"/staging/_completed_ranges"
    hdfs("-mkdir","-p",ready,done)
    (ROOT/"runtime").mkdir(exist_ok=True)
    with (ROOT/"runtime"/"phase3_writer.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        ready_files={p.rsplit("/",1)[-1] for p in hdfs("-ls","-C",ready).splitlines() if p.strip()}
        done_files={p.rsplit("/",1)[-1] for p in hdfs("-ls","-C",done).splitlines() if p.strip()}
        pending=sorted(ready_files-done_files)
        if not pending:
            print("NO_NEW_RANGE",flush=True)
            return
        name=pending[0]
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}__(cosmetics|multi_category)__b_[a-f0-9]{64}\.json",name):
            raise ValueError("Unexpected queue entry")
        m=json.loads(hdfs("-cat",ready+"/"+name))
        bid=m["batch_id"]
        if not re.fullmatch(r"b_[a-f0-9]{64}",bid) or not name.endswith("__"+bid+".json") or m["mode"] not in ["historical","incremental"]:
            raise ValueError("Invalid queue marker")
        subprocess.run([sys.executable,"scripts/submit.py","cluster",
                        "pipelines/silver_events/run_range.py","--batch-id",bid],cwd=ROOT,check=True)
        # Spark nonzero exit (including failed data reconciliation) leaves range pending.
        hdfs("-cp",ready+"/"+name,done+"/"+name)
        print("RANGE_QUEUE_COMPLETE "+name,flush=True)

if __name__=="__main__": main()
