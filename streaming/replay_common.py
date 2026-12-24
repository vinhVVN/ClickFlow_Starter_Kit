"""ETL13/14: separate DEV and approved replay scopes."""
import json, re, subprocess, tempfile, hashlib, gzip
from pathlib import Path
from common.bronze import RAW, require, validate_descriptor
from common.identity import stable_hash, event_id, batch_id

ROOT=Path(__file__).resolve().parents[1]
RESERVED=273086

def read_json(uri):
    return json.loads(subprocess.check_output(["hdfs","dfs","-cat",uri],text=True))

def scope(cfg,run):
    require(cfg["mode"]=="cluster","Use configured YARN/HDFS cluster")
    root=cfg["storage"]["root"].rstrip("/")
    if re.fullmatch(r"dev_[a-zA-Z0-9_]{1,48}",run):
        base=root+"/_etl1314_dev/"+run
        return dict(dev=True,topic="clickflow.etl1314."+run,target=base+"/bronze_events",
                    checkpoint=base+"/checkpoint",quarantine=base+"/technical_quarantine")
    require(run=="feb_replay","Unknown scope")
    gate=ROOT/"runtime"/"etl14_replay_release.txt"
    require(gate.is_file() and gate.read_text().strip()=="RELEASE_FEB_REPLAY","REPLAY_HOLD")
    require(read_json(root+"/staging/_phase3_cosmetics_v2/audit/incremental.json")
            =={"scope":"incremental","status":"PASS"},"Incremental audit required")
    base=root+"/checkpoints/replay/feb2020"
    return dict(dev=False,topic=cfg["kafka"]["topic"]+".replay.feb2020",
                target=root+"/tables/bronze/events",checkpoint=base+"/stream",
                quarantine=base+"/technical_quarantine")

def descriptors(cfg):
    root=cfg["storage"]["root"].rstrip("/")
    m=read_json(root+"/staging/_phase3_cosmetics_v2/ready/feb_replay.json")
    require(m["route"]=="feb_replay" and m["mode"]=="replay" and
        m["range"]==["2020-02-28","2020-02-29"] and m["records"]==RESERVED and
        sum(m["batches"].values())==RESERVED,"Replay route mismatch")
    ds=[]
    for bid,n in sorted(m["batches"].items()):
        require(re.fullmatch(r"b_[0-9a-f]{64}",bid),"Invalid batch ID")
        d=read_json(root+"/staging/_registration/"+bid+".json")
        validate_descriptor(d,root)
        require(d["batch_id"]==bid and d["record_count"]==n and
            d["source_id"]=="cosmetics" and d["source_file_id"]==m["source_file_id"] and
            d["ingestion_mode"]=="replay" and d["event_date"] in m["range"],"Descriptor mismatch")
        ds.append(d)
    return ds

def fixture_rows(run):
    sha=stable_hash("synthetic-etl1314",run)
    rows=[]
    for i in range(1,7):
        day="2020-02-28" if i<=4 else "2020-02-29"
        rows.append(dict(event_id=event_id("cosmetics",sha,i),source_id="cosmetics",
            source_file_id=sha,source_row_number=i,event_time=day+" 12:00:00 UTC",
            event_type=("view","cart","purchase")[i%3],product_id=str(100+i),
            category_id="10",category_code="dev",brand="synthetic",price="10.00",
            user_id="101",user_session="dev-session",batch_id=batch_id("cosmetics",sha,day,0),
            ingestion_mode="replay",source_error=None,raw_payload=None))
    return rows

def dev_messages(run,phase):
    rows=fixture_rows(run)
    require(phase in ("first","second"),"Invalid DEV phase")
    return [rows[i-1] for i in ([1,2,3,4,2] if phase=="first" else [3,5,6])]

def key(row):
    return stable_hash(row["source_id"],row["user_id"],row["user_session"])

def chunk_rows(d):
    # Download only one already staged gzip chunk at a time, never raw CSV.
    with tempfile.TemporaryDirectory(prefix="cf_replay_") as tmp:
        f=Path(tmp)/"chunk.jsonl.gz"
        with f.open("wb") as out:
            subprocess.run(["hdfs","dfs","-cat",d["chunk_uri"]],stdout=out,check=True)
        require(f.stat().st_size==d["chunk_bytes"],"Chunk size mismatch")
        sha=hashlib.sha256()
        with f.open("rb") as inp:
            for block in iter(lambda:inp.read(1024*1024),b""):sha.update(block)
        require(sha.hexdigest()==d["chunk_checksum"],"Chunk checksum mismatch")
        n=0
        with gzip.open(f,"rt",encoding="utf-8") as inp:
            for line in inp:
                row=json.loads(line)
                require(set(row)==set(RAW) and all(row[k]==d[k] for k in
                    ("source_id","source_file_id","batch_id","ingestion_mode")) and
                    row["event_id"]==event_id(row["source_id"],row["source_file_id"],row["source_row_number"]),
                    "Invalid staged row")
                n+=1
                yield row
        require(n==d["record_count"],"Chunk count mismatch")
