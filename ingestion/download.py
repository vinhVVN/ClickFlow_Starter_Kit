"""ETL05 source acquisition/verification (local, no Spark).
Use an existing verified CSV/GZ when possible. Direct URLs must serve CSV/GZ bytes,
not a Kaggle HTML page or ZIP. Registration/orchestration is a separate gate.
"""
import argparse
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import urlopen
from ingestion.source_io import binary_reader, rows
from common.identity import SOURCES

BUF = 1024 * 1024

def require(ok, msg):
    if not ok:
        raise ValueError(msg)

def utc_now():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()

def atomic_json(path, value):
    """Publish complete JSON only; never overwrite existing evidence."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        candidate = Path(tmp) / 'receipt.json'
        candidate.write_text(json.dumps(value, indent=2, ensure_ascii=False)+'\n', encoding='utf-8')
        os.link(candidate, path)  # atomic no-clobber, same filesystem

def check_source(path, source, sha256, raw_bytes):
    path = Path(path)
    require(source in SOURCES, 'invalid source_id')
    require(path.is_file() and not path.is_symlink(), 'source must be regular CSV/GZ file')
    require(path.name.lower().endswith(('.csv', '.csv.gz')), 'expected .csv or .csv.gz; extract only selected ZIP member')
    require(re.fullmatch('[0-9a-f]{64}', sha256) is not None and raw_bytes > 0, 'expected SHA-256 and raw bytes required')
    h = hashlib.sha256()
    n = 0
    with binary_reader(path) as f:
        for block in iter(lambda: f.read(BUF), b''):
            n += len(block)
            require(n <= raw_bytes, 'raw size exceeds expected; stop')
            h.update(block)
    require(n == raw_bytes and h.hexdigest() == sha256, 'raw file bytes/SHA-256 mismatch')
    # Confirm header/parser on the first logical row. Full record count verified at staging.
    with_header = rows(path)
    try:
        next(with_header, None)
    finally:
        with_header.close()
    return {'source_id':source, 'source_file_id':h.hexdigest(), 'raw_bytes':n,
            'download_bytes':path.stat().st_size, 'source_uri':str(path),
            'status':'SOURCE_VERIFIED_LOCAL', 'verified_at_utc':utc_now()}

def acquire(source, sha256, raw_bytes, *, local_file=None, url=None, destination=None, max_download_bytes=None):
    require(bool(local_file) != bool(url), 'provide exactly one local file or direct URL')
    if local_file:
        result = check_source(local_file, source, sha256, raw_bytes)
        result['acquisition']='existing_verified'
        return result
    require(destination and max_download_bytes and max_download_bytes > 0, 'URL mode requires destination and byte limit')
    require(urlsplit(url).scheme in ('https','http'), 'HTTP(S) direct URL required')
    path = Path(destination)
    require(path.name.lower().endswith(('.csv','.csv.gz')), 'destination must be .csv or .csv.gz')
    if path.exists():
        result = check_source(path, source, sha256, raw_bytes)
        result['acquisition']='reuse_verified_destination'
        return result
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        candidate = Path(tmp) / path.name
        n = 0
        with urlopen(url, timeout=60) as response, candidate.open('xb') as f:
            for block in iter(lambda:response.read(BUF), b''):
                n += len(block)
                require(n <= max_download_bytes, 'download byte budget exceeded')
                f.write(block)
        result = check_source(candidate, source, sha256, raw_bytes)
        os.link(candidate, path)  # publish only after verified; concurrent existing path fails safely
    result['source_uri']=str(path)
    result['acquisition']='downloaded_verified'
    return result

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source-id', choices=sorted(SOURCES), required=True)
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument('--input');g.add_argument('--url')
    p.add_argument('--destination');p.add_argument('--max-download-bytes',type=int)
    p.add_argument('--expected-sha256',required=True);p.add_argument('--expected-raw-bytes',type=int,required=True)
    p.add_argument('--receipt',required=True)
    a=p.parse_args()
    if Path(a.receipt).exists():p.error('receipt exists; use new receipt path')
    r=acquire(a.source_id,a.expected_sha256,a.expected_raw_bytes,local_file=a.input,url=a.url,destination=a.destination,max_download_bytes=a.max_download_bytes)
    atomic_json(a.receipt,r)
    print(json.dumps(r,indent=2,ensure_ascii=False))
if __name__=='__main__':main()
