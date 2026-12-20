"""Verify existing ETL02-checked real archives without copying or re-downloading."""
import argparse
import json
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from ingestion.download import acquire, atomic_json, utc_now

SOURCES={
 'multi_category':('fedd938409b5f836ec89b39c861b13dad99fc7cd9beb1fddd97a2d50488b5b80',5668612855,42448764),
 'cosmetics':('25b03eea9020a64f97659a4cbce9d801ca81872910ce72348bfa607817539755',545839412,4635837)
}
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--multi',required=True,help='Path to 2019-Oct.csv.gz (or identical raw CSV)')
    p.add_argument('--cosmetics',required=True,help='Path to extracted 2019-Nov.csv (or identical CSV.GZ)')
    p.add_argument('--output',required=True,help='Fresh directory, preferably under results/')
    a=p.parse_args();out=Path(a.output)
    if out.exists():p.error('output exists; choose another path')
    out.mkdir(parents=True)
    data={'task':'ETL05','scope':'REAL_SOURCE_BYTES_VERIFICATION_ONLY','verified_at_utc':utc_now(),'status':'FAIL','sources':{},'errors':[]}
    for source, path in [('multi_category',a.multi),('cosmetics',a.cosmetics)]:
        h,size,records=SOURCES[source]
        try:
            print('Verifying:',source,'(streamed hash; wait for complete result)',flush=True)
            value=acquire(source,h,size,local_file=path)
            value['expected_records_from_etl02']=records
            value['record_count_recomputed']=False
            data['sources'][source]=value
            atomic_json(out/(source+'_source_receipt.json'),value)
            print(source,'PASS',value['raw_bytes'],value['source_file_id'],flush=True)
        except Exception as exc:
            data['errors'].append(f'{source}: {type(exc).__name__}: {exc}')
    if not data['errors']:
        data['total_raw_bytes']=sum(v['raw_bytes'] for v in data['sources'].values())
        data['total_expected_records_from_etl02']=sum(v['expected_records_from_etl02'] for v in data['sources'].values())
        data['status']='PASS'
    data['not_verified']=['Full source record counts not recomputed here; ETL02 supplies expected counts','Full-source staging, HDFS, Spark, Bronze']
    atomic_json(out/'etl05_real_source_verification.json',data)
    print('ETL05 REAL SOURCE CHECK:',data['status'])
    for x in data['errors']:print('ERROR:',x)
    return 0 if data['status']=='PASS' else 1
if __name__=='__main__':sys.exit(main())
