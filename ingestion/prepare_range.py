"""Build one bounded route using ETL05/06, transfer immutable staging to HDFS,
then publish a small ready marker. Does not write Bronze or Silver.
"""
import argparse, json, subprocess, sys
from pathlib import Path
from datetime import date
from common.config_loader import load_config
from ingestion.stage_source import stage
from ingestion.source_io import digest_raw
from scripts.prepare_bronze_batch import prepare

ROOT=Path(__file__).resolve().parents[1]

def hdfs(*args, capture=False, check=True):
    return subprocess.run(["hdfs","dfs",*map(str,args)],check=check,text=True,capture_output=capture)

def names(path):
    r=hdfs("-ls","-C",path,capture=True)
    return {x.rsplit("/",1)[-1] for x in r.stdout.splitlines() if x.strip()}

def upload_files(paths, dest):
    hdfs("-mkdir","-p",dest)
    existing=names(dest)
    missing=[p for p in paths if p.name not in existing]
    if missing:
        hdfs("-put",*missing,dest)
    # Existing bytes are not assumed verified: the range job validates every descriptor and SHA256.
    print("STAGING_TRANSFER "+json.dumps({"directory":dest,"new":len(missing),"existing":len(paths)-len(missing)}),flush=True)

def put_metadata(p,dest):
    hdfs("-mkdir","-p",dest)
    uri=dest+"/"+p.name
    if hdfs("-test","-e",uri,check=False).returncode==0:
        r=subprocess.check_output(["hdfs","dfs","-cat",uri])
        if r!=p.read_bytes(): raise ValueError("Existing metadata has other bytes: "+uri)
    else:
        hdfs("-put",p,dest)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config",default=str(ROOT/"configs/cluster.yaml"))
    p.add_argument("--input",required=True,type=Path)
    p.add_argument("--source-id",default="cosmetics",choices=["cosmetics","multi_category"])
    p.add_argument("--from-date",required=True)
    p.add_argument("--to-date",required=True)
    p.add_argument("--mode",required=True,choices=["historical","incremental","replay"])
    p.add_argument("--exclude-invalid-time",action="store_true")
    p.add_argument("--upload-raw",action="store_true",help="Only upload source CSV if absent")
    p.add_argument("--expected-sha256")
    p.add_argument("--expected-records",type=int)
    p.add_argument("--max-output-bytes",type=int,default=2_000_000_000)
    a=p.parse_args()
    lo,hi=map(date.fromisoformat,(a.from_date,a.to_date))
    if lo>hi: p.error("invalid date interval")
    cfg=load_config(a.config)
    if cfg["mode"]!="cluster": p.error("expected cluster config")
    root=cfg["storage"]["root"].rstrip("/")
    raw=a.input.resolve()
    if raw.suffix.lower()!=".csv": p.error("This transfer helper expects an uncompressed CSV; source_io supports gzip separately")
    digest,size=digest_raw(raw)
    if a.expected_sha256 and digest!=a.expected_sha256: raise ValueError("Raw SHA256 mismatch")
    # Do not upload the 2019-Nov CSV again: it already exists.
    source_dir=root+"/source/"+a.source_id
    source_uri=source_dir+"/"+raw.name
    hdfs("-mkdir","-p",source_dir)
    if hdfs("-test","-e",source_uri,check=False).returncode!=0:
        if not a.upload_raw: raise ValueError("Raw not found on HDFS. Use --upload-raw only for a new source file.")
        hdfs("-put",raw,source_dir)
    if int(hdfs("-stat","%b",source_uri,capture=True).stdout.strip())!=size:
        raise ValueError("Existing HDFS source size differs. Refuse overwrite.")
    route=f"{lo}_to_{hi}"
    local=ROOT/"runtime"/"phase3_stage"/a.source_id/digest/a.mode/route
    local.parent.mkdir(parents=True,exist_ok=True)
    if not local.exists():
        stage(a.source_id,raw,local,50000,a.max_output_bytes,str(lo),str(hi),a.mode,not a.exclude_invalid_time)
    mf=local/"manifest.json"
    if not mf.is_file(): raise ValueError("Partial stage. Review it; no overwrite or automatic cleanup.")
    m=json.loads(mf.read_text())
    if m["range"]!=[str(lo),str(hi)] or m["mode"]!=a.mode or m["source_file_id"]!=digest:
        raise ValueError("Existing route is incompatible")
    if a.exclude_invalid_time and any(c["event_date"] is None for c in m["chunks"]):
        raise ValueError("Existing route includes invalid-time chunks")
    base=root+"/staging/"+a.source_id+"/"+a.mode+"/"+route
    reg=local.parent/(route+"_registration")
    ds=prepare(local,50000,root,source_uri,base,reg,
               expected_source=a.source_id,expected_digest=digest,expected_raw=size,
               expected_records=a.expected_records)
    upload_files([local/c["chunk_file"] for c in m["chunks"]],base)
    put_metadata(mf,base)
    upload_files([reg/(d["batch_id"]+".json") for d in ds],root+"/staging/_registration")
    # Replay is intentionally not queued for batch ingestion. A future Kafka job consumes this stage.
    anchor=ds[0]["batch_id"]
    if a.mode!="replay":
        marker=reg/(f"{lo}__{a.source_id}__{anchor}.json")
        marker.write_text(json.dumps({"batch_id":anchor,"source":a.source_id,"mode":a.mode,
                                     "range":m["range"],"records":m["selected_records"]},sort_keys=True)+"\n")
        put_metadata(marker,root+"/staging/_ready_ranges")
    print("RANGE_PREPARED "+json.dumps({"range":m["range"],"records":m["selected_records"],
          "chunks":len(ds),"anchor":anchor,"raw_bytes":size,"sha256":digest,"stage_uri":base,"mode":a.mode}),flush=True)

if __name__=="__main__": main()
