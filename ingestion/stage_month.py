"""Split a complete monthly CSV into disjoint routes in one parsing pass.
Same 50k chunks, event_id, batch_id, gzip format and manifest contract as ETL05.
No Spark, HDFS or Airflow dependency in the local staging function.
"""
import calendar
import gzip
import json
import tempfile
from collections import defaultdict
from datetime import date, timedelta, datetime
from pathlib import Path
from common.identity import event_id, batch_id
from ingestion.source_io import rows, digest_raw
from ingestion.stage_source import utc_day, file_sha


def require(ok, message):
    if not ok:
        raise ValueError(message)


def route_calendar(month):
    # Accept exactly a full calendar month, reject holes/overlap.
    parsed = datetime.strptime(month["file"], "%Y-%b.csv")
    first = date(parsed.year, parsed.month, 1)
    last = date(parsed.year, parsed.month, calendar.monthrange(parsed.year, parsed.month)[1])
    day_map = {}
    ids = set()
    for r in month["routes"]:
        require(r["id"] not in ids, "Duplicate route ID")
        ids.add(r["id"])
        require(r["mode"] in {"legacy","historical","incremental","replay"}, "Bad route mode")
        low, high = date.fromisoformat(r["from"]), date.fromisoformat(r["to"])
        require(first <= low <= high <= last, "Route outside calendar month")
        while low <= high:
            day = low.isoformat()
            require(day not in day_map, "Overlapping routes: "+day)
            day_map[day] = r
            low += timedelta(days=1)
    require(len(day_map) == (last-first).days+1, "Routes do not cover the whole month")
    unknown = next((r for r in month["routes"] if r["mode"]=="legacy"), None)
    unknown = unknown or next(r for r in month["routes"] if r["mode"]=="historical")
    return day_map, unknown


def stage_month(month, raw, out, source_uri, max_bytes=2_000_000_000, max_rows=50_000):
    raw, out = Path(raw), Path(out)
    require(raw.name == month["file"] and raw.is_file(), "Wrong monthly input file")
    day_map, unknown = route_calendar(month)
    digest, size = digest_raw(raw)
    require(month.get("expected_sha256", digest)==digest, "Raw SHA256 changed")
    if out.exists():
        evidence=json.loads((out/"inventory.json").read_text())
        require(evidence["sha256"]==digest and evidence["raw_bytes"]==size and
                evidence["routes"]==month["routes"] and evidence["max_rows"]==max_rows and
                evidence["source_uri"]==source_uri, "Existing stage has different source/plan")
        require(all((out/r["id"]/"manifest.json").is_file() for r in month["routes"] if r["mode"]!="legacy"),
                "Existing stage is incomplete")
        return evidence
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".month_build_",dir=out.parent) as tmp:
        tmp=Path(tmp)
        active, indexes, entries = {}, defaultdict(int), defaultdict(list)
        counts, day_counts = defaultdict(int), defaultdict(int)
        total_bytes, input_n = 0, 0
        legacy_ids=defaultdict(int)
        for r in month["routes"]:
            if r["mode"]!="legacy": (tmp/r["id"]).mkdir()
        def close(key):
            nonlocal total_bytes
            f, handle, path, bid, n, r, day = active.pop(key)
            f.close(); handle.close()
            chunk_bytes=path.stat().st_size
            total_bytes+=chunk_bytes
            require(total_bytes <= max_bytes, "Local staging disk budget exceeded")
            entries[r["id"]].append({
                "batch_id":bid,"source_id":"cosmetics","source_file_id":digest,
                "source_uri":source_uri,"checksum":digest,"event_date":None if day=="unknown" else day,
                "ingestion_mode":r["mode"],"chunk_file":path.name,"chunk_checksum":file_sha(path),
                "chunk_bytes":chunk_bytes,"record_count":n,"status":"PREPARED"})
        try:
            for n, record, error, payload in rows(raw):
                input_n=n
                day=utc_day(record["event_time"])
                if day is None:
                    route=unknown; day="unknown"
                else:
                    require(day in day_map, "Timestamp outside source month: "+day)
                    route=day_map[day]
                rid=route["id"]; counts[rid]+=1; day_counts[day]+=1
                if route["mode"]=="legacy":
                    index=legacy_ids[day]//max_rows
                    legacy_ids[day]+=1
                    continue
                key=(rid,day)
                if key not in active:
                    i=indexes[key]; indexes[key]+=1
                    bid=batch_id("cosmetics",digest,day,i)
                    path=tmp/rid/(bid+".jsonl.gz")
                    handle=path.open("wb")
                    f=gzip.GzipFile(filename="",fileobj=handle,mode="wb",mtime=0)
                    active[key]=[f,handle,path,bid,0,route,day]
                a=active[key]
                payload_row={**record,"event_id":event_id("cosmetics",digest,n),
                    "source_id":"cosmetics","source_file_id":digest,"source_row_number":n,
                    "batch_id":a[3],"ingestion_mode":route["mode"],"source_error":error,"raw_payload":payload}
                a[0].write((json.dumps(payload_row,ensure_ascii=False,separators=(",",":"))+"\n").encode())
                a[4]+=1
                if a[4]>=max_rows: close(key)
                if n%10000==0:
                    require(total_bytes+sum(x[1].tell() for x in active.values())<=max_bytes,"Stage disk budget exceeded")
            for key in list(active): close(key)
        finally:
            for f,h,*_ in active.values(): f.close();h.close()
        require(input_n>0 and input_n==sum(counts.values()),"Monthly reconciliation failed")
        require(input_n==month.get("expected_records",input_n),"Raw record count changed")
        require(all(day_counts[d]>0 for d in day_map),"Empty calendar day cannot certify ETL09 coverage")
        if "legacy_records" in month:
            require(sum(legacy_ids.values())==month["legacy_records"],"Legacy Nov-01 rows (including invalid times) differ; stop")
        legacy_batches={}
        for day,n in legacy_ids.items():
            for i in range((n+max_rows-1)//max_rows):
                legacy_batches[batch_id("cosmetics",digest,day,i)]=min(max_rows,n-i*max_rows)
        for r in month["routes"]:
            rid=r["id"]
            require(counts[rid]>0,"Empty route: "+rid)
            if r["mode"]=="legacy": continue
            m={"source_id":"cosmetics","source_file_id":digest,"raw_bytes":size,
               "logical_records":input_n,"selected_records":counts[rid],
               "range":[r["from"],r["to"]],"mode":r["mode"],
               "chunks":sorted(entries[rid],key=lambda x:(x["event_date"] or "",x["batch_id"]))}
            (tmp/rid/"manifest.json").write_text(json.dumps(m,ensure_ascii=False,indent=2)+"\n")
        evidence={"file":month["file"],"sha256":digest,"raw_bytes":size,"source_uri":source_uri,
                  "logical_records":input_n,"route_records":dict(counts),"legacy_batches":legacy_batches,
                  "day_records":dict(day_counts),"routes":month["routes"],"max_rows":max_rows,
                  "compressed_stage_bytes":total_bytes}
        (tmp/"inventory.json").write_text(json.dumps(evidence,sort_keys=True,indent=2)+"\n")
        tmp.rename(out)
        return evidence
