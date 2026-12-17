"""Small pure-Python reference oracle. NOT the production distributed pipeline."""
from collections import defaultdict
from datetime import datetime, timezone
from common.identity import event_id,session_key,entity_key
from ingestion.source_io import digest_raw,rows

def time_utc(s):
    t=datetime.fromisoformat(s.replace(' UTC','+00:00').replace('Z','+00:00'))
    if t.tzinfo is None: raise ValueError('missing timezone')
    return t.astimezone(timezone.utc)

def events(file,source):
    checksum,_=digest_raw(file)
    result=[]
    for n,r,e,_ in rows(file):
        if e:raise ValueError('oracle expects valid fixture')
        r.update(event_id=event_id(source,checksum,n),source_id=source,
                 session_key=session_key(source,r['user_id'],r['user_session']),
                 product_key=entity_key(source,r['product_id']),ts=time_utc(r['event_time']))
        result.append(r)
    return result

def funnel(records):
    """Assume all fixture sessions finalized; deduplicate only by stable event identity."""
    unique={r['event_id']:r for r in records}
    groups=defaultdict(list)
    for r in unique.values():groups[(r['session_key'],r['product_key'])].append(r)
    n1=n2=n3=cart=abandoned=0
    for group in groups.values():
        v=[r['ts'] for r in group if r['event_type']=='view']
        c=[r['ts'] for r in group if r['event_type']=='cart']
        p=[r['ts'] for r in group if r['event_type']=='purchase']
        if v:
            n1+=1
            cv=[t for t in c if t>min(v)]
            if cv:
                n2+=1
                if any(t>min(cv) for t in p):n3+=1
        if c:
            cart+=1
            if not any(t>min(c) for t in p):abandoned+=1
    return {'events':len(unique),'sessions':len({r['session_key'] for r in unique.values()}),'pairs':len(groups),'viewed_pairs':n1,'cart_after_view_pairs':n2,'purchased_after_cart_pairs':n3,'cart_pairs':cart,'abandoned_pairs':abandoned,'conversion_rate':n3/n1 if n1 else None}

def ml_prefix(group, finalized):
    ordered=sorted(group,key=lambda r:r['ts'])
    if len(ordered)<3:return {'status':'too_short'}
    cutoff=ordered[2]['ts']
    if len(ordered)>3 and ordered[3]['ts']==cutoff:return {'status':'ambiguous_cutoff'}
    prefix=ordered[:3]
    if any(r['event_type']=='purchase' for r in prefix):return {'status':'already_purchased'}
    return {'status':'eligible','view_count':sum(r['event_type']=='view' for r in prefix),
            'cart_count':sum(r['event_type']=='cart' for r in prefix),
            'elapsed_seconds':int((cutoff-prefix[0]['ts']).total_seconds()),
            'label':int(any(r['event_type']=='purchase' and r['ts']>cutoff for r in ordered[3:])) if finalized else None}
