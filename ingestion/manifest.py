"""ETL05 verify immutable local stage manifests; no HDFS or Delta publication.
A local PREPARED field emitted by stage_source is not a registered Bronze manifest.
Production registration remains an explicit TODO until INF08/catalog and verified HDFS paths.
"""
import argparse
from collections import defaultdict
from datetime import date
import gzip
import json
from pathlib import Path
from ingestion.source_io import FIELDS
from ingestion.stage_source import file_sha, utc_day
from ingestion.download import require, atomic_json, utc_now
from common.identity import SOURCES, event_id, batch_id

def verify(root, *, max_rows, expected_source=None, expected_digest=None, expected_raw=None, expected_records=None, require_all=False, max_logical_records=100_000_000):
    root=Path(root)
    m=json.loads((root/'manifest.json').read_text(encoding='utf-8'))
    s=m['source_id'];fid=m['source_file_id'];n=m['logical_records']
    require(s in SOURCES and max_rows>0 and 0<=n<=max_logical_records, 'invalid source/rows/budget')
    # Validate digest format even if no chunk.
    event_id(s, fid, 1)
    for actual,expected,label in [(s,expected_source,'source'),(fid,expected_digest,'digest'),(m['raw_bytes'],expected_raw,'raw bytes'),(n,expected_records,'records')]:
        require(expected is None or actual==expected, 'manifest '+label+' mismatch')
    require(m['mode'] in ('historical','incremental','replay'), 'invalid mode')
    lo,hi=m['range']
    for d in (lo,hi):
        if d:date.fromisoformat(d)
    require(not lo or not hi or lo<=hi,'invalid range')
    seen=bytearray((n+7)//8); batches=set(); count=0; day_chunks=defaultdict(list)
    records_by_day=defaultdict(int);errors=defaultdict(int);fingerprint=[]
    for c in m['chunks']:
        bid=c['batch_id'];day=c['event_date'];fname=c['chunk_file']
        require(bid not in batches and fname==bid+'.jsonl.gz' and Path(fname).name==fname, 'duplicate batch or unsafe filename')
        batches.add(bid);day_chunks[day or 'unknown'].append(bid)
        require(c['source_id']==s and c['source_file_id']==fid and c['checksum']==fid and c['ingestion_mode']==m['mode'], 'chunk metadata mismatch')
        p=root/fname
        require(p.is_file() and not p.is_symlink() and p.stat().st_size==c['chunk_bytes'] and file_sha(p)==c['chunk_checksum'],'chunk size/SHA mismatch: '+fname)
        k=0
        with gzip.open(p,'rt',encoding='utf-8') as f:
            for line in f:
                r=json.loads(line); k+=1
                require(set(r)==set(FIELDS)|{'event_id','source_id','source_file_id','source_row_number','batch_id','ingestion_mode','source_error','raw_payload'}, 'unexpected staging fields')
                num=r['source_row_number']
                require(type(num) is int and 1<=num<=n, 'invalid logical row number')
                idx,bit=divmod(num-1,8)
                require(not(seen[idx] & (1<<bit)), 'repeated logical row number')
                seen[idx]|=1<<bit
                require(r['source_id']==s and r['source_file_id']==fid and r['batch_id']==bid and r['ingestion_mode']==m['mode'] and r['event_id']==event_id(s,fid,num),'record identity mismatch')
                require(utc_day(r['event_time'])==day,'record date mismatch')
                require(day is None or ((not lo or lo<=day) and (not hi or day<=hi)), 'record outside route')
                if r['source_error']:
                    require(r['source_error']=='FIELD_COUNT' and r['raw_payload'] is not None,'structural error payload lost')
                    errors[r['source_error']]+=1
        require(0<k==c['record_count']<=max_rows,'chunk record count mismatch')
        count+=k;records_by_day[day or 'unknown']+=k
        fingerprint.append({'batch_id':bid,'chunk_checksum':c['chunk_checksum'],'record_count':k,'event_date':day})
    for day,bids in day_chunks.items():
        require(set(bids)=={batch_id(s,fid,day,i) for i in range(len(bids))},'batch identity/chunk indexes mismatch')
    require(count==m['selected_records']<=n, 'manifest total mismatch')
    if require_all:require(count==n,'expected all source records')
    require({p.name for p in root.glob('*.jsonl.gz')}=={c['chunk_file'] for c in m['chunks']} and not list(root.glob('*.partial')), 'extra/missing/partial chunk files')
    return {'status':'LOCAL_VERIFIED','verified_at_utc':utc_now(),'source_id':s,'source_file_id':fid,'raw_bytes':m['raw_bytes'],
            'logical_records':n,'selected_records':count,'unique_event_ids':count,'chunk_count':len(batches),
            'mode':m['mode'],'range':m['range'],'records_by_day':dict(records_by_day),'source_errors':dict(errors),
            'chunk_fingerprints':sorted(fingerprint,key=lambda c:c['batch_id']),
            'registered_to_bronze':False,'manifest_sha256':file_sha(root/'manifest.json')}

def compare(a,b):
    keys=('source_id','source_file_id','raw_bytes','logical_records','selected_records','mode','range','chunk_fingerprints')
    require(all(a[k]==b[k] for k in keys),'retry changed identity/content/count or route')
    return True

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--stage-dir',required=True);p.add_argument('--max-rows-per-chunk',type=int,required=True)
    p.add_argument('--expected-source-id');p.add_argument('--expected-sha256');p.add_argument('--expected-raw-bytes',type=int);p.add_argument('--expected-records',type=int)
    p.add_argument('--require-all',action='store_true');p.add_argument('--compare-stage-dir');p.add_argument('--output',required=True)
    a=p.parse_args()
    opts=dict(max_rows=a.max_rows_per_chunk,expected_source=a.expected_source_id,expected_digest=a.expected_sha256,expected_raw=a.expected_raw_bytes,expected_records=a.expected_records,require_all=a.require_all)
    z=verify(a.stage_dir,**opts)
    if a.compare_stage_dir:
        z['retry_stable']=compare(z,verify(a.compare_stage_dir,**opts))
    atomic_json(a.output,z)
    print(json.dumps({k:v for k,v in z.items() if k!='chunk_fingerprints'},indent=2))
if __name__=='__main__':main()
