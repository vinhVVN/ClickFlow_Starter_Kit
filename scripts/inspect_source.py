"""Bounded-memory profile of source CSV/GZ; not full Spark Data Quality analysis."""
import argparse, collections, json, sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from ingestion.source_io import digest_raw, rows, FIELDS

def inspect(path):
    digest,size=digest_raw(path); counts=collections.Counter(); missing=collections.Counter(); bad=0; n=0
    lo=hi=None
    from datetime import datetime, timezone
    invalid_time=0
    for _,r,e,_ in rows(path):
        n+=1; bad+=bool(e); counts[r.get('event_type') or '<empty>']+=1
        for k in FIELDS:
            if r[k] is None or not str(r[k]).strip(): missing[k]+=1
        try:
            dt=datetime.fromisoformat((r['event_time'] or '').replace(' UTC','+00:00').replace('Z','+00:00'))
            if dt.tzinfo is None: raise ValueError('missing timezone')
            t=dt.astimezone(timezone.utc).isoformat()
            lo=t if lo is None else min(lo,t); hi=t if hi is None else max(hi,t)
        except (ValueError,TypeError): invalid_time+=1
    return {'input':str(path),'download_bytes':Path(path).stat().st_size,'raw_bytes':size,'raw_sha256':digest,'logical_records':n,'event_type_counts':dict(counts),'missing_counts':dict(missing),'bad_field_count':bad,'invalid_time':invalid_time,'min_event_time_utc':lo,'max_event_time_utc':hi}
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--input',required=True);a=p.parse_args();print(json.dumps(inspect(a.input),ensure_ascii=False,indent=2))
