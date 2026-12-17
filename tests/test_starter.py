import ast,csv,gzip,json,tempfile,unittest,xml.etree.ElementTree as ET
from pathlib import Path
from collections import defaultdict
from common.identity import event_id,session_key,feature_id
from ingestion.stage_source import stage
from ingestion.source_io import digest_raw,rows
from reference_logic import events,funnel,ml_prefix
ROOT=Path(__file__).resolve().parents[1]
F=ROOT/'tests/fixtures'; E=ROOT/'tests/expected'

def staged_rows(path,manifest):
    result=[]
    for c in manifest['chunks']:
        with gzip.open(path/c['chunk_file'],'rt',encoding='utf-8') as f: result.extend(json.loads(x) for x in f)
    return result

class StarterTests(unittest.TestCase):
    def test_event_identity_stable_and_source_separated(self):
        digest,_=digest_raw(F/'multi.csv')
        self.assertEqual(event_id('multi_category',digest,1),event_id('multi_category',digest,1))
        self.assertNotEqual(event_id('multi_category',digest,1),event_id('multi_category',digest,2))
        self.assertNotEqual(event_id('multi_category',digest,1),event_id('cosmetics',digest,1))
        self.assertNotEqual(session_key('multi_category',1,'s1'),session_key('cosmetics',1,'s1'))
        self.assertEqual(feature_id('s','2019-10-03T08:00:00Z'),feature_id('s','2019-10-03T15:00:00+07:00'))
    def test_stage_chunk_gzip_plain_and_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            t=Path(tmp); gz=t/'raw.csv.gz'
            with gzip.open(gz,'wb') as g:g.write((F/'multi.csv').read_bytes())
            a=stage('multi_category',F/'multi.csv',t/'one',max_rows=3)
            b=stage('multi_category',gz,t/'two',max_rows=3)
            self.assertEqual(a['raw_bytes'],b['raw_bytes']);self.assertEqual(a['source_file_id'],b['source_file_id'])
            self.assertEqual(a['selected_records'],7);self.assertEqual(len(a['chunks']),3)
            x=staged_rows(t/'one',a);y=staged_rows(t/'two',b)
            self.assertEqual(x,y);self.assertEqual(len({r['event_id'] for r in x}),7)
            self.assertTrue((t/'one'/'manifest.json').is_file())
            with self.assertRaises(FileExistsError):stage('multi_category',F/'multi.csv',t/'one')
    def test_stage_budget_fails_without_ready_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            out=Path(tmp)/'out'
            with self.assertRaises(RuntimeError):stage('multi_category',F/'multi.csv',out,max_rows=1,max_bytes=1)
            self.assertFalse((out/'manifest.json').exists())
    def test_invalid_field_count_preserved(self):
        raw=list(rows(F/'invalid.csv'))
        self.assertEqual(len(raw),6);self.assertEqual(raw[-1][2],'FIELD_COUNT');self.assertIsNotNone(raw[-1][3])
    def test_ordered_funnel_late_retry(self):
        expected=json.loads((E/'funnel.json').read_text()); a=events(F/'multi.csv','multi_category')+events(F/'cosmetics.csv','cosmetics'); b=events(F/'late_multi.csv','multi_category')
        self.assertEqual(funnel(a),expected['initial'])
        self.assertEqual(funnel(a+b),expected['after_late']);self.assertEqual(funnel(a+b+b),expected['after_late'])
    def test_tied_funnel_does_not_invent_order(self):
        a=events(F/'multi.csv','multi_category')[:3];a[1]['ts']=a[0]['ts']
        self.assertEqual(funnel(a)['cart_after_view_pairs'],0)
    def test_ml_prefix_and_future_label(self):
        groups=defaultdict(list)
        for r in events(F/'ml_events.csv','multi_category'):groups[r['user_session']].append(r)
        expected=json.loads((E/'ml.json').read_text())
        for k,v in expected.items(): self.assertEqual(ml_prefix(groups[k],k!='m15'),v,k)
        old=ml_prefix(groups['m10'],True);changed=ml_prefix(groups['m10'][:3],True)
        self.assertEqual(old.pop('label'),1);self.assertEqual(changed.pop('label'),0);self.assertEqual(old,changed)
    def test_machine_contract_and_ddl_consistent(self):
        d = json.loads(
            (ROOT / 'contracts/tables.json').read_text(encoding='utf-8')
        )

        sql = (ROOT / 'contracts/create_tables.sql').read_text(encoding='utf-8')
        self.assertEqual(len(d['tables']),21)
        for name,t in d['tables'].items():
            cols={c['name'] for c in t['columns']};self.assertEqual(len(cols),len(t['columns']))
            self.assertTrue(set(t['key']).issubset(cols));self.assertIn('CREATE TABLE IF NOT EXISTS '+name,sql)
            self.assertIn("${ROOT}/"+t['location'],sql)
            for c in t['columns']:self.assertIn(c['name']+' '+c['type'],sql)
        self.assertNotIn('DROP TABLE','\n'.join(line for line in sql.splitlines() if not line.startswith('--')).upper())
    def test_python_syntax_and_xml_templates(self):
        for p in list(ROOT.rglob('*.py'))+list(ROOT.rglob('*.py.example')):ast.parse(p.read_text(encoding='utf-8'),filename=str(p))
        for p in ROOT.rglob('*.xml.example'):ET.parse(p)
if __name__=='__main__':unittest.main()
