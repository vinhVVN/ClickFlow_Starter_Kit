"""Read plain/gzip CSV without materializing the uncompressed file."""
import csv, gzip, hashlib, io
from pathlib import Path
FIELDS=['event_time','event_type','product_id','category_id','category_code','brand','price','user_id','user_session']

def binary_reader(path):
    p=Path(path)
    return gzip.open(p,'rb') if p.suffix.lower()=='.gz' else p.open('rb')

def digest_raw(path):
    h=hashlib.sha256(); size=0
    with binary_reader(path) as f:
        for b in iter(lambda:f.read(1024*1024),b''):
            h.update(b); size+=len(b)
    return h.hexdigest(),size

def rows(path):
    with binary_reader(path) as f:
        with io.TextIOWrapper(f, encoding='utf-8-sig', newline='') as text:
            reader=csv.reader(text,strict=True)
            header=next(reader,None)
            if header!=FIELDS: raise ValueError(f'Unexpected CSV header: {header!r}')
            for number, row in enumerate(reader,1):
                error=None; payload=None
                if len(row)!=len(FIELDS):
                    import json
                    error='FIELD_COUNT'; payload=json.dumps(row,ensure_ascii=False)
                    row=(row+[None]*len(FIELDS))[:len(FIELDS)]
                yield number,dict(zip(FIELDS,row)),error,payload
