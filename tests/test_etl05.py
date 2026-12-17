import gzip, json, tempfile, unittest, threading, functools
from pathlib import Path
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from ingestion.download import acquire, atomic_json
from ingestion.manifest import verify, compare
from ingestion.stage_source import stage
from ingestion.source_io import digest_raw

F=Path(__file__).resolve().parent/'fixtures'

class ETL05Tests(unittest.TestCase):
    def test_local_download_adopt_and_wrong_digest(self):
        f=F/'multi.csv'; h,n=digest_raw(f)
        r=acquire('multi_category',h,n,local_file=f)
        self.assertEqual(r['source_file_id'],h)
        with self.assertRaises(ValueError): acquire('multi_category','0'*64,n,local_file=f)
    def test_http_fetch_and_reuse_no_overwrite(self):
        class Quiet(SimpleHTTPRequestHandler):
            def log_message(self,*args):pass
        f=F/'multi.csv';h,n=digest_raw(f)
        srv=ThreadingHTTPServer(('127.0.0.1',0),functools.partial(Quiet,directory=str(F)))
        th=threading.Thread(target=srv.serve_forever,daemon=True);th.start()
        try:
            url=f'http://127.0.0.1:{srv.server_port}/multi.csv'
            with tempfile.TemporaryDirectory() as t:
                dest=Path(t)/'multi.csv'
                r=acquire('multi_category',h,n,url=url,destination=dest,max_download_bytes=n)
                self.assertEqual(r['acquisition'],'downloaded_verified')
                r=acquire('multi_category',h,n,url=url,destination=dest,max_download_bytes=n)
                self.assertEqual(r['acquisition'],'reuse_verified_destination')
                self.assertEqual(dest.read_bytes(),f.read_bytes())
                other=Path(t)/'bad.csv'
                with self.assertRaises(ValueError):acquire('multi_category',h,n,url=url,destination=other,max_download_bytes=1)
                self.assertFalse(other.exists())
        finally:srv.shutdown();srv.server_close();th.join()
    def test_verify_retry_and_namespace(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t); results=[]
            for source,file,count,chunks in [('multi_category','multi.csv',7,3),('cosmetics','cosmetics.csv',3,1)]:
                a=p/(source+'a');b=p/(source+'b')
                for x in (a,b):stage(source,F/file,x,max_rows=3,max_bytes=1_000_000)
                m=verify(a,max_rows=3,expected_records=count,require_all=True)
                self.assertEqual(m['chunk_count'],chunks);self.assertEqual(m['unique_event_ids'],count)
                self.assertTrue(compare(m,verify(b,max_rows=3,require_all=True)))
                results.append(set(c['batch_id'] for c in m['chunk_fingerprints']))
                with self.assertRaises(FileExistsError):stage(source,F/file,a,max_rows=3)
            self.assertFalse(results[0]&results[1])
    def test_corrupt_chunk_is_rejected(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'stage';m=stage('multi_category',F/'multi.csv',p,max_rows=3)
            f=p/m['chunks'][0]['chunk_file']
            with f.open('ab') as o:o.write(b'corrupt')
            with self.assertRaises(ValueError):verify(p,max_rows=3)
    def test_invalid_field_preserved_and_partial_not_ready(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);a=p/'invalid'
            stage('multi_category',F/'invalid.csv',a,max_rows=3)
            r=verify(a,max_rows=3,expected_records=6,require_all=True)
            self.assertEqual(r['source_errors'],{'FIELD_COUNT':1})
            self.assertEqual(r['records_by_day']['unknown'],1)
            b=p/'partial'
            with self.assertRaises(RuntimeError):stage('multi_category',F/'multi.csv',b,max_rows=1,max_bytes=1)
            with self.assertRaises(FileNotFoundError):verify(b,max_rows=1)
    def test_disjoint_routes_and_invalid_time_once(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t); source=p/'route.csv'
            header=(F/'multi.csv').read_text().splitlines()[0]
            body=['2019-10-01 00:00:00 UTC,view,101,1,x,demo,10,1,s1',
                  '2019-10-21 00:00:00 UTC,cart,101,1,x,demo,10,1,s1',
                  '2019-10-28 00:00:00 UTC,purchase,101,1,x,demo,10,1,s1',
                  'bad-time,view,101,1,x,demo,10,1,s2']
            source.write_text(header+'\n'+'\n'.join(body)+'\n',encoding='utf-8')
            modes=[('historical','2019-10-01','2019-10-20',True,2),
                   ('incremental','2019-10-21','2019-10-27',False,1),
                   ('replay','2019-10-28','2019-10-31',False,1)]
            ids=set(); total=0
            for mode,lo,hi,include,count in modes:
                d=p/mode
                m=stage('multi_category',source,d,max_rows=3,from_date=lo,to_date=hi,mode=mode,include_invalid_time=include)
                r=verify(d,max_rows=3,expected_records=4)
                self.assertEqual(r['selected_records'],count)
                self.assertEqual(r['records_by_day'].get('unknown',0),1 if include else 0)
                for c in m['chunks']:
                    with gzip.open(d/c['chunk_file'],'rt',encoding='utf-8') as f:
                        for line in f:
                            eid=json.loads(line)['event_id']
                            self.assertNotIn(eid,ids);ids.add(eid);total+=1
            self.assertEqual(total,4)
    def test_evidence_no_clobber(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'r.json';atomic_json(p,{'a':1})
            with self.assertRaises(FileExistsError):atomic_json(p,{'a':2})
            self.assertEqual(json.loads(p.read_text()),{'a':1})
