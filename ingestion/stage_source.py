"""Create bounded JSONL.GZ chunks with immutable event identity and a manifest.
Output is local staging, not a Lakehouse table. TV2 uploads/verifies chunks and registers manifest.
A partial directory without manifest is NOT ready; do not ingest it. Use a fresh output path.
"""
import argparse, gzip, hashlib, json, os
from pathlib import Path
from datetime import datetime, timezone, date
from common.identity import SOURCES,event_id,batch_id
from ingestion.source_io import digest_raw, rows

def utc_day(s):
    try:
        t=datetime.fromisoformat((s or '').replace(' UTC','+00:00').replace('Z','+00:00'))
        if t.tzinfo is None: return None
        return t.astimezone(timezone.utc).date().isoformat()
    except (ValueError,TypeError): return None

def file_sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
    return h.hexdigest()

def stage(source_id,input_path,output,max_rows=50000,max_bytes=2_000_000_000,from_date=None,to_date=None,mode='historical',include_invalid_time=True):
    if source_id not in SOURCES or max_rows<1 or max_bytes<1: raise ValueError('invalid stage arguments')
    if mode not in ('historical','incremental','replay'):raise ValueError('invalid mode')
    for d in (from_date,to_date):
        if d:date.fromisoformat(d)
    if from_date and to_date and from_date>to_date:raise ValueError('invalid date range')
    output=Path(output); output.mkdir(parents=True,exist_ok=False)
    digest,raw_bytes=digest_raw(input_path)
    # Bound open files: each active day keeps only one writer; close least recently used when >32 days.
    from collections import OrderedDict, defaultdict
    active=OrderedDict(); indexes=defaultdict(int); entries=[]; total=0; selected=0; input_n=0
    def close(day):
        nonlocal total
        handle, raw_handle, partial, final, bid, count = active.pop(day)
        handle.close();raw_handle.close();partial.rename(final)
        b=final.stat().st_size;total+=b
        entries.append({'batch_id':bid,'source_id':source_id,'source_file_id':digest,'source_uri':str(input_path),'checksum':digest,'event_date':day if day!='unknown' else None,'ingestion_mode':mode,'chunk_file':final.name,'chunk_checksum':file_sha(final),'chunk_bytes':b,'record_count':count,'status':'PREPARED'})
        if total>max_bytes:raise RuntimeError('Stage disk budget exceeded; stop and review partial output')
    try:
        for n,r,error,payload in rows(input_path):
            input_n=n; day=utc_day(r['event_time'])
            if day is None:
                if not include_invalid_time:continue
                day='unknown'
            elif (from_date and day<from_date) or (to_date and day>to_date):continue
            if day not in active:
                if len(active)>=32:close(next(iter(active)))
                idx=indexes[day];indexes[day]+=1;bid=batch_id(source_id,digest,day,idx)
                final=output/(bid+'.jsonl.gz');partial=output/(final.name+'.partial')
                raw_handle=partial.open('wb')
                handle=gzip.GzipFile(filename='',mode='wb',fileobj=raw_handle,mtime=0)
                active[day]=[handle,raw_handle,partial,final,bid,0]
            a=active[day];active.move_to_end(day)
            record={**r,'event_id':event_id(source_id,digest,n),'source_id':source_id,'source_file_id':digest,'source_row_number':n,'batch_id':a[4],'ingestion_mode':mode,'source_error':error,'raw_payload':payload}
            a[0].write((json.dumps(record,ensure_ascii=False,separators=(',',':'))+'\n').encode('utf-8'))
            a[5]+=1;selected+=1
            if a[5]>=max_rows:close(day)
            if total+sum(x[1].tell() for x in active.values())>max_bytes:raise RuntimeError('Stage disk budget exceeded; review partial output')
        for day in list(active):close(day)
        manifest={'source_id':source_id,'source_file_id':digest,'raw_bytes':raw_bytes,'logical_records':input_n,'selected_records':selected,'range':[from_date,to_date],'mode':mode,'chunks':sorted(entries,key=lambda x:(x['event_date'] or '',x['batch_id']))}
        tmp=output/'manifest.json.partial';tmp.write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n',encoding='utf-8');tmp.rename(output/'manifest.json')
        return manifest
    finally:
        for a in active.values():a[0].close();a[1].close()
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--source-id',choices=sorted(SOURCES),required=True);p.add_argument('--input',required=True);p.add_argument('--output',required=True);p.add_argument('--max-rows-per-chunk',type=int,default=50000);p.add_argument('--max-output-bytes',type=int,default=2_000_000_000);p.add_argument('--from-date');p.add_argument('--to-date');p.add_argument('--mode',choices=['historical','incremental','replay'],default='historical');p.add_argument('--exclude-invalid-time',action='store_true');a=p.parse_args()
    m=stage(a.source_id,a.input,a.output,a.max_rows_per_chunk,a.max_output_bytes,a.from_date,a.to_date,a.mode,not a.exclude_invalid_time)
    print(json.dumps({k:v for k,v in m.items() if k!='chunks'},indent=2));print('chunks',len(m['chunks']))
