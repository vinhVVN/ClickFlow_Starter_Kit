"""ETL04 local contract evidence only; never writes production or changes config."""
import argparse
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.identity import event_id, entity_key, session_key, batch_id
from ingestion.source_io import rows, digest_raw
from scripts.inspect_source import inspect

SOURCES = {
    'multi_category': ('multi.csv', 7, {'view': 3, 'cart': 2, 'purchase': 2}, '2019-10-01', '2019-11-01'),
    'cosmetics': ('cosmetics.csv', 3, {'view': 1, 'cart': 1, 'remove_from_cart': 1}, '2019-11-01', '2019-12-01'),
}
MODES = ['historical', 'incremental', 'replay']
FIXTURE = ROOT / 'tests' / 'fixtures'


def require(condition, msg):
    if not condition:
        raise ValueError(msg)


def dump(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check_schema():
    path = ROOT / 'contracts' / 'tables.json'
    sql_path = ROOT / 'contracts' / 'create_tables.sql'
    contract = json.loads(path.read_text(encoding='utf-8'))
    sql = sql_path.read_text(encoding='utf-8')
    require(contract['version'] == '1.0', 'Unexpected contract version')
    # Match each table body separately; split on commas only outside DECIMAL(...).
    blocks = re.findall(r"CREATE TABLE IF NOT EXISTS\s+([\w.]+)\s*\((.*?)\)\s+USING\s+DELTA\s+LOCATION\s+'([^']+)'\s*;", sql, re.S | re.I)
    tables = {name: (body, location) for name, body, location in blocks}
    require(len(blocks) == len(tables) == len(contract['tables']) == 21, 'Expected 21 distinct contract tables')
    require(set(tables) == set(contract['tables']), 'JSON/DDL table names differ')
    checks = {}
    for name, schema in contract['tables'].items():
        body, location = tables[name]
        pieces = re.split(r',\s*(?![^()]*\))', body.strip())
        actual = [tuple(p.strip().split(None, 1)) for p in pieces]
        expected = [(c['name'], c['type']) for c in schema['columns']]
        require(actual == expected, f'Ordered columns/type mismatch: {name}')
        require(location == '${ROOT}/' + schema['location'], f'Location mismatch: {name}')
        require(set(schema['key']) <= {c[0] for c in expected}, f'Key not found: {name}')
        checks[name] = {'column_count': len(expected), 'owner': schema['owner'], 'key': schema['key'], 'status': 'PASS'}
    return contract, {'count': len(checks), 'tables': checks,
                      'tables_json_sha256': sha(path), 'ddl_sha256': sha(sql_path)}


def check_routes():
    import yaml
    path = ROOT / 'configs' / 'sources.yaml'
    config = yaml.safe_load(path.read_text(encoding='utf-8'))
    require(set(config['sources']) == set(SOURCES), 'Unexpected source IDs')
    require(config['raw_budget_bytes'] == {'min': 5000000000, 'max': 7000000000}, 'Unexpected raw budget')
    result = {}
    for source, (_, _, _, start, end) in SOURCES.items():
        routes = config['sources'][source]['routes']
        require([r['mode'] for r in routes] == MODES, f'{source}: must define historical, incremental, replay')
        cursor = date.fromisoformat(start)
        normalized = []
        for route in routes:
            first = date.fromisoformat(str(route['from']))
            last = date.fromisoformat(str(route['to']))
            require(first == cursor and last >= first, f'{source}: gap, overlap, or invalid date range')
            days = (last-first).days + 1
            normalized.append({'mode': route['mode'], 'from': first.isoformat(), 'to': last.isoformat(), 'days': days})
            cursor = last + timedelta(days=1)
        require(cursor == date.fromisoformat(end), f'{source}: coverage does not match selected input month')
        result[source] = {'routes': normalized, 'planned_coverage_start': start, 'planned_complete_through_exclusive': end}
    return {'sources_yaml_sha256': sha(path), 'planned_routes': result,
            'note': 'Date plan only; not an observed source_progress or route-level event measurement.'}


def fixture_evidence(contract, out):
    sample, identity, profiles = [], [], {}
    ordered_cols = [c['name'] for c in contract['tables']['silver.fact_events']['columns']]
    for source, (filename, count, expected_counts, _, _) in SOURCES.items():
        path = FIXTURE / filename
        profile = inspect(path)
        profile['input'] = 'tests/fixtures/' + filename
        require(profile['logical_records'] == count and profile['event_type_counts'] == expected_counts,
                f'{source}: fixture count/type mismatch')
        require(profile['bad_field_count'] == profile['invalid_time'] == 0, f'{source}: invalid fixture')
        require(not profile['missing_counts'], f'{source}: unexpected missing fixture field')
        profiles[source] = profile
        dump(out / f'fixture_{source}_profile.json', profile)
        fid, _ = digest_raw(path)
        for n, r, err, payload in rows(path):
            require(err is None, 'Unexpected fixture structure error')
            ts = datetime.fromisoformat(r['event_time'].replace(' UTC', '+00:00')).astimezone(timezone.utc)
            day = ts.date().isoformat()
            eid = event_id(source, fid, n)
            # All clean fixtures have one UTC date and <50000 rows (chunk index 0).
            sample_row = {
                'event_id': eid, 'source_id': source, 'event_time': ts.isoformat(), 'event_date': day,
                'event_type': r['event_type'].strip().lower(),
                'product_id': str(int(r['product_id'])), 'category_id': str(int(r['category_id'])),
                'category_code': r['category_code'].strip().lower() or 'unknown',
                'brand': r['brand'].strip().lower() or 'unknown',
                'price': format(Decimal(r['price']).quantize(Decimal('0.0001')), 'f'),
                'user_id': str(int(r['user_id'])), 'user_session': r['user_session'].strip(),
                'user_key': entity_key(source, r['user_id']), 'product_key': entity_key(source, r['product_id']),
                'session_missing': False, 'price_valid': True,
                'batch_id': batch_id(source, fid, day, 0), 'ingested_at': None,
            }
            require(set(sample_row) == set(ordered_cols), 'Sample does not conform to Silver field names')
            sample.append({col: sample_row[col] for col in ordered_cols})
            identity.append({'source_id': source, 'source_file_id': fid, 'source_row_number': n,
                             'event_id': eid, 'batch_id_fixture': sample_row['batch_id'],
                             'session_key_for_TV3': session_key(source, r['user_id'], r['user_session'])})
    require(len(sample) == len({r['event_id'] for r in sample}) == 10, 'Expected 10 distinct event IDs')
    example = [next(r for r in sample if r['source_id'] == s) for s in SOURCES]
    require(example[0]['user_id'] == example[1]['user_id'] == '1', 'Expected same raw user in fixture')
    require(example[0]['user_key'] != example[1]['user_key'] and example[0]['product_key'] != example[1]['product_key'],
            'Namespaced user/product collision')
    require(identity[0]['session_key_for_TV3'] != identity[7]['session_key_for_TV3'], 'Session key collision')
    invalid = list(rows(FIXTURE / 'invalid.csv'))
    require(len(invalid) == 6 and invalid[-1][2] == 'FIELD_COUNT' and invalid[-1][3] is not None,
            'Invalid fixture structural preservation failed')
    dump(out / 'etl04_fixture_sample.json', {
        'scope': 'Synthetic fixture illustration ONLY; not actual Spark/Delta output, not production handoff',
        'serialization': 'BIGINT and DECIMAL represented as strings to preserve precision in JSON. SQL contract unchanged.',
        'ingested_at': 'null placeholder; actual Bronze job populates ingestion time',
        'batch_id': 'Computed for clean fixture day and chunk_index=0; production dates are different',
        'table': 'silver.fact_events', 'rows': sample, 'identity_examples': identity,
        'invalid_expected_only': {'input': 6, 'valid': 2, 'quarantine': 4,
                                  'note': 'Requires ETL07/08 Spark tests; only FIELD_COUNT preservation verified here.'},
        'reference_funnel_expected': json.loads((ROOT / 'tests' / 'expected' / 'funnel.json').read_text(encoding='utf-8'))
    })
    return {'total_fixture_events': len(sample), 'unique_event_ids': len({r['event_id'] for r in sample}),
            'source_counts': dict(Counter(r['source_id'] for r in sample)),
            'namespace_separation': 'PASS', 'invalid_field_count_preservation': 'PASS',
            'fixture_sha256': {s: p['raw_sha256'] for s,p in profiles.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, help='new empty output directory')
    args = parser.parse_args()
    out = Path(args.output).resolve()
    if out.exists() and any(out.iterdir()):
        parser.error('Output directory is not empty; use a fresh path')
    out.mkdir(parents=True, exist_ok=True)
    evidence = {'task': 'ETL04', 'scope': 'LOCAL_CONTRACT_REVIEW_ONLY',
                'generated_at_utc': datetime.now(timezone.utc).isoformat(),
                'python': sys.version.split()[0], 'status': 'FAIL', 'checks': {}, 'errors': []}
    actions = [('schema', check_schema), ('routes', check_routes)]
    contract = None
    for name, fn in actions:
        try:
            result = fn()
            if name == 'schema':
                contract, result = result
            evidence['checks'][name] = {'status': 'PASS', **result}
        except Exception as exc:
            evidence['checks'][name] = {'status': 'FAIL'}
            evidence['errors'].append(f'{name}: {type(exc).__name__}: {exc}')
    try:
        if contract is None:
            raise ValueError('Schema check did not pass')
        evidence['checks']['fixtures'] = {'status': 'PASS', **fixture_evidence(contract, out)}
    except Exception as exc:
        evidence['checks']['fixtures'] = {'status': 'FAIL'}
        evidence['errors'].append(f'fixtures: {type(exc).__name__}: {exc}')
    try:
        cmd = [sys.executable, '-m', 'unittest', 'discover', '-s', 'tests', '-v']
        run = subprocess.run(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                             text=True, encoding='utf-8', errors='replace')
        (out / 'etl04_unittest.txt').write_text(run.stdout, encoding='utf-8')
        match = re.search(r'Ran (\d+) tests?', run.stdout)
        count = int(match.group(1)) if match else 0
        require(run.returncode == 0 and count >= 9 and re.search(r'^OK\s*$', run.stdout, re.M),
                'Starter tests failed or expected baseline of at least 9 tests not reached')
        evidence['checks']['unittest'] = {'status': 'PASS', 'tests_run': count, 'exit_code': run.returncode}
    except Exception as exc:
        evidence['checks']['unittest'] = {'status': 'FAIL'}
        evidence['errors'].append(f'unittest: {type(exc).__name__}: {exc}')
    try:
        git = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=ROOT, capture_output=True, text=True)
        evidence['repo_head_before_commit'] = git.stdout.strip() if git.returncode == 0 else None
    except OSError:
        evidence['repo_head_before_commit'] = None
    evidence['status'] = 'PASS' if not evidence['errors'] else 'FAIL'
    evidence['not_verified'] = ['Actual full-source bytes and per-route counts (ETL01-03/05)',
                                'Leader approval and handoff', 'Spark cleaning/quarantine, Delta, HDFS, Airflow, Kafka']
    dump(out / 'etl04_verification.json', evidence)
    print('ETL04 LOCAL CONTRACT CHECK:', evidence['status'])
    for name, result in evidence['checks'].items():
        print(f"  {name}: {result['status']}")
    for error in evidence['errors']:
        print('  ERROR:', error)
    print('Evidence written to:', out)
    return 0 if evidence['status'] == 'PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
