"""Run ETL05 local fixture evidence. No real dataset, HDFS, Spark, or table writes."""
import argparse
from pathlib import Path
import re
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from ingestion.download import acquire, atomic_json, require, utc_now
from ingestion.manifest import verify, compare
from ingestion.stage_source import stage

FIXTURES={'multi_category':('multi.csv',7,717,'ace6b33d9c12f994bab837946788b97d75cc381ad12327ca4e4545da02dcb69c',3),
          'cosmetics':('cosmetics.csv',3,369,'8d97a6a4fb60d51e64f78ec2f918b3ecd3785058a311474d8265574801632035',1)}

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',required=True);a=p.parse_args()
    out=Path(a.output).resolve()
    if out.exists():p.error('output exists; use a fresh directory')
    out.mkdir(parents=True)
    v={'task':'ETL05','scope':'SYNTHETIC_LOCAL_FIXTURE_ONLY','generated_at_utc':utc_now(),'python':sys.version.split()[0],'status':'FAIL','checks':{},'errors':[]}
    try:
        command=[sys.executable,'-m','unittest','discover','-s','tests','-v']
        r=subprocess.run(command,cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,encoding='utf-8',errors='replace')
        (out/'etl05_unittest.txt').write_text(r.stdout,encoding='utf-8')
        m=re.search(r'Ran (\d+) tests?',r.stdout)
        require(r.returncode==0 and m and int(m.group(1))>=16 and re.search(r'^OK\s*$',r.stdout,re.M),'tests failed or fewer than 16 tests')
        v['checks']['unittest']={'status':'PASS','tests_run':int(m.group(1)),'exit_code':r.returncode}
        all_bids=set();total=0;entries={}
        for source,(filename,count,size,sha,nchunks) in FIXTURES.items():
            inp=ROOT/'tests'/'fixtures'/filename
            receipt=acquire(source,sha,size,local_file=inp)
            receipt['source_uri']='tests/fixtures/'+filename
            atomic_json(out/(source+'_source_receipt.json'),receipt)
            # Keep fixture-only chunks with evidence. Retry copies are explicitly not extra production batches.
            first=out/'fixture_chunks'/source/'first'
            retry=out/'fixture_chunks'/source/'retry'
            for dest in (first,retry):
                stage(source,Path('tests/fixtures')/filename,dest,max_rows=3,max_bytes=1_000_000)
            opts=dict(max_rows=3,expected_source=source,expected_digest=sha,expected_raw=size,expected_records=count,require_all=True)
            x=verify(first,**opts);y=verify(retry,**opts)
            require(compare(x,y) and x['chunk_count']==nchunks,'retry or chunk count mismatch')
            ids={c['batch_id'] for c in x['chunk_fingerprints']}
            require(not all_bids & ids,'source batch collision')
            all_bids.update(ids);total+=x['selected_records']
            atomic_json(out/(source+'_manifest_verification.json'),{**x,'retry_stable':True,'retry_manifest_sha256':y['manifest_sha256']})
            entries[source]={'status':'PASS','records':count,'chunks':nchunks,'source_file_id':sha,'retry_stable':True}
        require(total==10 and len(all_bids)==4,'fixture totals mismatch')
        v['checks']['source_acquisition_staging_manifest_retry']={'status':'PASS','sources':entries,'distinct_events':total,'distinct_batches':len(all_bids)}
        invalid=out/'fixture_chunks'/'invalid'
        stage('multi_category',Path('tests/fixtures/invalid.csv'),invalid,max_rows=3,max_bytes=1_000_000)
        x=verify(invalid,max_rows=3,expected_source='multi_category',expected_records=6,require_all=True)
        require(x['source_errors']=={'FIELD_COUNT':1} and x['records_by_day']['unknown']==1,'invalid fixture preservation mismatch')
        atomic_json(out/'invalid_manifest_verification.json',x)
        v['checks']['invalid_preservation']={'status':'PASS','input':6,'staged':6,'invalid_timestamp_unknown':1,'field_count':1}
        v['status']='PASS'
    except Exception as exc:
        v['errors'].append(f'{type(exc).__name__}: {exc}')
    v['not_verified']=['Actual full-source bytes (verify separately using download.py)','Full-source route counts and staging','HDFS upload and Bronze manifest registration','Spark Silver quarantine or production dedup']
    atomic_json(out/'etl05_verification.json',v)
    print('ETL05 FIXTURE CHECK:',v['status'])
    for k,x in v['checks'].items():print(' ',k+':',x['status'])
    if v['status']=='PASS':
        print('  10 clean fixture events, 4 distinct batch IDs, retries stable')
        print('  invalid fixture: 6 staged; unknown day=1, FIELD_COUNT=1 (not Silver)')
    for x in v['errors']:print('ERROR:',x)
    print('Evidence:',out)
    return 0 if v['status']=='PASS' else 1
if __name__=='__main__':
    # Run from repository root. Relative source paths in local manifests are reproducible.
    import os
    os.chdir(ROOT)
    sys.exit(main())
