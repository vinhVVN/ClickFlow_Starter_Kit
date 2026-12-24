"""TV2 route coordinator. One stage per CSV, one Spark app per processing range.
Airflow invokes this program; it is not itself a scheduler.
"""
import argparse, hashlib, json, os, subprocess, sys, tempfile, fcntl
from pathlib import Path
from ingestion.source_io import digest_raw
from ingestion.stage_month import stage_month, route_calendar
from scripts.prepare_bronze_batch import prepare
from common.config_loader import load_config

ROOT=Path(__file__).resolve().parents[1]
PLAN=ROOT/"configs/phase3_cosmetics.json"

def hdfs(*args, binary=False):
    return subprocess.check_output(["hdfs","dfs",*map(str,args)], text=not binary)

def exists(uri):
    return subprocess.run(["hdfs","dfs","-test","-e",uri],check=False).returncode==0

def list_names(uri):
    return {x.rsplit("/",1)[-1] for x in hdfs("-ls","-C",uri).splitlines() if x.strip()} if exists(uri) else set()

def upload_once(paths, dest):
    hdfs("-mkdir","-p",dest)
    old=list_names(dest)
    needed=[str(p) for p in paths if p.name not in old]
    if needed: hdfs("-put","-t",2,*needed,dest)
    print("HDFS_TRANSFER "+json.dumps({"dest":dest,"uploaded":len(needed),"reused":len(paths)-len(needed)}),flush=True)

def put_bytes_immutable(data, uri):
    parent,name=uri.rsplit("/",1)
    hdfs("-mkdir","-p",parent)
    if exists(uri):
        if hdfs("-cat",uri,binary=True)!=data: raise ValueError("Immutable HDFS metadata conflict: "+uri)
        return
    with tempfile.TemporaryDirectory() as t:
        p=Path(t)/name;p.write_bytes(data);hdfs("-put",p,parent)

def put_json_immutable(obj,uri):
    put_bytes_immutable((json.dumps(obj,sort_keys=True,indent=2)+"\n").encode(),uri)

def read_json(uri):
    return json.loads(hdfs("-cat",uri))

def sha_hdfs(uri):
    p=subprocess.Popen(["hdfs","dfs","-cat",uri],stdout=subprocess.PIPE)
    h=hashlib.sha256()
    try:
        for chunk in iter(lambda:p.stdout.read(1024*1024),b""):h.update(chunk)
        if p.wait()!=0: raise RuntimeError("HDFS raw readback failed")
        return h.hexdigest()
    finally:
        if p.poll() is None: p.kill();p.wait()
        p.stdout.close()

def plan():
    p=json.loads(PLAN.read_text())
    ids=[]
    for m in p["months"]:
        route_calendar(m);ids.extend(r["id"] for r in m["routes"])
    if len(set(ids))!=len(ids):raise ValueError("Duplicate route ID")
    return p

def root_uri():
    cfg=load_config(ROOT/"configs/cluster.yaml")
    if cfg["mode"]!="cluster": raise ValueError("Expected cluster config")
    return cfg["storage"]["root"].rstrip("/")

def paths(root):
    b=root+"/staging/_phase3_cosmetics_v2"
    return b+"/ready",b+"/done",b+"/inventory",b+"/audit"

def preflight(p,root):
    local=ROOT/p["local_dir"]
    total=0
    for m in p["months"]:
        f=local/m["file"]
        if not f.is_file(): raise FileNotFoundError(f"Missing raw source: {f}")
        z=f.stat().st_size
        if z<=0:raise ValueError(f"Empty CSV: {f}")
        total+=z
        print("SOURCE_FILE",m["file"],z,flush=True)
    # A previous Phase3A range uses a different immutable descriptor inventory.
    for d in ("_ready_ranges","_completed_ranges"):
        if any(n.endswith(".json") for n in list_names(root+"/staging/"+d)):
            raise RuntimeError("Previous phase3A queue found; stop and reconcile before changing route boundaries")
    print("SOURCE_INVENTORY raw_bytes="+str(total)+" files="+str(len(p["months"])),flush=True)
    if total<5_000_000_000:
        print("SCOPE_WARNING: raw bytes below original 5 GB target; confirm instructor-approved scope",flush=True)
    submit("audit_cosmetics.py","legacy")

def submit(job,bid):
    subprocess.run([sys.executable,"scripts/submit.py","cluster","pipelines/silver_events/"+job,
                    "--batch-id",bid],cwd=ROOT,check=True)

def ensure_registration(ds,reg,root):
    dest=root+"/staging/_registration"
    hdfs("-mkdir","-p",dest)
    old=list_names(dest)
    # Compare all pre-existing descriptors before publishing any new route marker.
    matched=[d for d in ds if d["batch_id"]+".json" in old]
    if matched:
        # One cat operation; JSON decoder handles concatenated objects.
        blob=hdfs("-cat",*(dest+"/"+d["batch_id"]+".json" for d in matched))
        dec=json.JSONDecoder();i=0;actual={}
        while i<len(blob):
            while i<len(blob) and blob[i].isspace():i+=1
            if i==len(blob):break
            d,i=dec.raw_decode(blob,i)
            if d["batch_id"] in actual: raise ValueError("Duplicate existing descriptor")
            actual[d["batch_id"]]=d
        if actual!={d["batch_id"]:d for d in matched}:
            raise ValueError("Existing descriptor conflict; do not overwrite staged/committed batch")
    return dest

def prepare_month(p,m,root):
    ready,done,inv,_=paths(root)
    local=ROOT/p["local_dir"]/m["file"]
    source=root+"/source/cosmetics/"+m["file"]
    stage_dir=ROOT/"runtime"/"phase3_cosmetics_v2"/m["file"].removesuffix(".csv")
    inventory=stage_month(m,local,stage_dir,source,p["max_stage_bytes_per_month"])
    source_dir=source.rsplit("/",1)[0]
    hdfs("-mkdir","-p",source_dir)
    inv_uri=inv+"/"+m["file"]+".json"
    # Verify SHA-256 of existing raw once; new file copied once, then read back once.
    if exists(inv_uri):
        if read_json(inv_uri)!=inventory:raise ValueError("Remote monthly inventory conflict")
        if not exists(source):raise ValueError("Previously verified raw file missing")
    else:
        if not exists(source):hdfs("-put",local,source_dir)
        if int(hdfs("-stat","%b",source).strip())!=inventory["raw_bytes"] or sha_hdfs(source)!=inventory["sha256"]:
            raise ValueError("HDFS raw file does not match local source")
        put_json_immutable(inventory,inv_uri)
    if int(hdfs("-stat","%b",source).strip())!=inventory["raw_bytes"]:raise ValueError("HDFS raw file changed")
    for r in m["routes"]:
        rid=r["id"]
        if r["mode"]=="legacy":continue
        base=root+"/staging/cosmetics/"+r["mode"]+"/"+r["from"]+"_to_"+r["to"]
        mf=stage_dir/rid/"manifest.json"
        stage=json.loads(mf.read_text())
        reg=stage_dir/"registration"/rid
        ds=prepare(stage_dir/rid,50000,root,source,base,reg,
                   expected_source="cosmetics",expected_digest=inventory["sha256"],
                   expected_raw=inventory["raw_bytes"],expected_records=inventory["logical_records"])
        # Never mix with ranges from another routing plan.
        descriptor_dir=ensure_registration(ds,reg,root)
        upload_once([stage_dir/rid/c["chunk_file"] for c in stage["chunks"]],base)
        put_bytes_immutable(mf.read_bytes(),base+"/manifest.json")
        upload_once([reg/(d["batch_id"]+".json") for d in ds],descriptor_dir)
        marker={"route":rid,"month":m["file"],"mode":r["mode"],"range":stage["range"],
                "source_file_id":inventory["sha256"],"records":stage["selected_records"],
                "batches":{d["batch_id"]:d["record_count"] for d in ds},"anchor":ds[0]["batch_id"]}
        put_json_immutable(marker,ready+"/"+rid+".json")
        print("ROUTE_PREPARED "+json.dumps(marker|{"batches":len(ds)}),flush=True)
    print("MONTH_STAGED "+json.dumps({"file":m["file"],"raw_records":inventory["logical_records"],
          "route_records":inventory["route_records"],"raw_bytes":inventory["raw_bytes"]}),flush=True)

def run_route(r,root):
    ready,done,_,_=paths(root);rid=r["id"]
    if r["mode"] not in ("historical","incremental"):raise ValueError("Replay route must use Kafka; legacy already committed")
    marker=read_json(ready+"/"+rid+".json")
    if marker["range"]!=[r["from"],r["to"]] or marker["mode"]!=r["mode"] or marker["route"]!=rid:
        raise ValueError("Queue/plan mismatch")
    if exists(done+"/"+rid+".json"):
        if read_json(done+"/"+rid+".json")!=marker:raise ValueError("Done marker conflict")
        print("ROUTE_ALREADY_COMPLETE "+rid,flush=True);return
    submit("run_range.py",marker["anchor"])
    put_json_immutable(marker,done+"/"+rid+".json")
    print("ROUTE_COMPLETE "+rid,flush=True)

def audit(root,mode):
    submit("audit_cosmetics.py",mode)
    put_json_immutable({"status":"PASS","scope":mode},paths(root)[3]+"/"+mode+".json")

def incremental_release_through(inc):
    """Local operator approval. Missing file or HOLD means no writes."""
    path=ROOT/"runtime"/"etl10_release_through.txt"
    try:
        release=path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    if release in ("","HOLD"):
        return None
    if release not in {r["to"] for r in inc}:
        raise ValueError("Invalid ETL10 release date; use HOLD or an incremental route end date")
    return release

def next_incremental(p,root):
    inc=[r for m in p["months"] for r in m["routes"] if r["mode"]=="incremental"]
    release=incremental_release_through(inc)
    if release is None:
        print("INCREMENTAL_HOLD no date approved",flush=True)
        return
    _,done,_,audit_dir=paths(root)
    historical=audit_dir+"/historical.json"
    if not exists(historical) or read_json(historical)!={"status":"PASS","scope":"historical"}:
        raise RuntimeError("Historical audit not complete; incremental blocked")
    for r in inc:
        if not exists(done+"/"+r["id"]+".json"):
            if r["to"]>release:
                print("INCREMENTAL_HOLD "+json.dumps({"next_route":r["id"],"release_through":release}),flush=True)
                return
            print("INCREMENTAL_RELEASED "+json.dumps({"route":r["id"],"release_through":release}),flush=True)
            run_route(r,root)
            break
    if release==inc[-1]["to"] and all(exists(done+"/"+r["id"]+".json") for r in inc):
        if not exists(audit_dir+"/incremental.json"):audit(root,"incremental")
        else:print("NO_NEW_INCREMENTAL_ROUTE",flush=True)

def main():
    a=argparse.ArgumentParser()
    a.add_argument("command",choices=["preflight","stage","run","audit","incremental"])
    a.add_argument("target",nargs="?");args=a.parse_args()
    p=plan();root=root_uri()
    (ROOT/"runtime").mkdir(exist_ok=True)
    # Protect against accidental manual concurrent execution on this submit host.
    with (ROOT/"runtime"/"phase3_writer.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if args.command=="preflight":preflight(p,root)
        elif args.command=="stage":
            m=next(m for m in p["months"] if m["file"]==args.target)
            prepare_month(p,m,root)
        elif args.command=="run":
            r=next(r for m in p["months"] for r in m["routes"] if r["id"]==args.target)
            if r["mode"]=="incremental":
                raise RuntimeError("Incremental routes require the controlled incremental command")
            run_route(r,root)
        elif args.command=="audit":
            if args.target not in ("historical","incremental"):raise ValueError("Bad audit scope")
            audit(root,args.target)
        elif args.command=="incremental":next_incremental(p,root)

if __name__=="__main__":main()
