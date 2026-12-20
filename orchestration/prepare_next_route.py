"""Prepare the next approved historical/incremental route from a local source plan.
No route is marked prepared before HDFS upload succeeds. No replay via batch.
"""
import hashlib, json, subprocess, sys
from pathlib import Path
from common.config_loader import load_config

ROOT=Path(__file__).resolve().parents[1]

def ls_names(path):
    return {x.rsplit("/",1)[-1] for x in subprocess.check_output(
        ["hdfs","dfs","-ls","-C",path],text=True).splitlines() if x.strip()}

def main():
    root=load_config(ROOT/"configs/cluster.yaml")["storage"]["root"].rstrip("/")
    ready=root+"/staging/_ready_ranges"; done=root+"/staging/_completed_ranges"
    subprocess.run(["hdfs","dfs","-mkdir","-p",ready,done],check=True)
    if ls_names(ready)-ls_names(done):
        print("PENDING_RANGE_EXISTS: let the processing task finish first",flush=True)
        return
    plan=ROOT/"runtime"/"phase3_routes.json"
    if not plan.exists():
        print("NO_ROUTE_PLAN",flush=True); return
    routes=json.loads(plan.read_text())
    receipts=ROOT/"runtime"/"phase3_route_receipts"
    receipts.mkdir(parents=True,exist_ok=True)
    for r in sorted(routes,key=lambda x:(x["from_date"],x["source_id"])):
        if r["mode"] not in ("historical","incremental"):
            raise ValueError("Use the Kafka producer for replay routes")
        key=hashlib.sha256(json.dumps(r,sort_keys=True).encode()).hexdigest()
        if (receipts/key).exists(): continue
        if not Path(r["input"]).is_file():
            print("WAITING_FOR_SOURCE "+r["input"],flush=True); return
        cmd=[sys.executable,"-m","ingestion.prepare_range"]
        for k in ("input","source_id","from_date","to_date","mode","expected_sha256","expected_records"):
            if k in r: cmd += ["--"+k.replace("_","-"),str(r[k])]
        for k in ("upload_raw","exclude_invalid_time"):
            if r.get(k): cmd.append("--"+k.replace("_","-"))
        subprocess.run(cmd,cwd=ROOT,check=True)
        (receipts/key).touch(exist_ok=False)
        return
    print("NO_NEW_SOURCE_ROUTE",flush=True)

if __name__=="__main__": main()
