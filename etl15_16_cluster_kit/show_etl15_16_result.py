#!/usr/bin/env python3
"""Read result.json only; no Spark/HDFS/YARN access."""
import argparse
import json
from pathlib import Path
p=argparse.ArgumentParser()
p.add_argument('result',type=Path)
p.add_argument('--section',choices=['benchmark','tests','all'],default='all')
a=p.parse_args()
r=json.loads(a.result.read_text())
print('APP:',r.get('app_id'),' MASTER:',r.get('master'),' STATUS:',r.get('status'))
print('SANDBOX:',r.get('root'))
if r.get('status')!='PASS':
    raise SystemExit('No PASS: '+str(r.get('error','incomplete')))
if a.section in ('benchmark','all'):
    print('\nEXP02: history={history_rows:,} + incoming={new_rows:,} = {total_rows:,}'.format(**r))
    print('Executor hosts:',', '.join(r.get('executor_hosts',[])))
    print('Multi-node:',r.get('multi_node_executors'),' Metrics complete:',r.get('benchmark_metrics_complete'))
    f=r['benchmark']['full']; i=r['benchmark']['incremental']
    print(f"{'Metric':24s} {'Full':>16s} {'Incremental':>16s} {'Reduction':>12s}")
    for k in ('seconds','inputBytes','shuffleReadBytes','shuffleWriteBytes','diskBytesSpilled'):
        x,y=f.get(k),i.get(k)
        if x is None or y is None:
            print(f'{k:24s} unavailable'); continue
        rate=f'{(1-y/x)*100:.2f}%' if x else 'n/a'
        print(f'{k:24s} {x:16,.3f} {y:16,.3f} {rate:>12s}' if k=='seconds' else f'{k:24s} {x:16,} {y:16,} {rate:>12s}')
    if i['seconds']>0:
        print(f"Speedup (full/incremental): {f['seconds']/i['seconds']:.2f}x")
    print('\nPARITY (excluding updated_batch_id where applicable)')
    print(f"{'Table':35s} {'Full':>12s} {'Incremental':>12s} {'Diff':>8s}")
    for v in r['parity']:
        print(f"{v['table']:35s} {v['full_rows']:12,} {v['incremental_rows']:12,} {v['different_rows']:8,}")
if a.section in ('tests','all'):
    t=r['tests']
    q=t['T06']; retry=t['T15_silver_merge']; pub=t['T10']
    print('\nT06 invalid events and quarantine retry:',q['status'])
    print(f"Input={q['input']} Valid={q['valid']} Quarantine={q['quarantine']} After retry={q['quarantine_after_retry']}")
    for row in q['rows']:
        print('  ',row['event_time'],row['event_type'],row['_reason'] or 'VALID')
    print('\nT15 same-batch retry:',retry['status'])
    print(f"Before={retry['before']:,} After={retry['after']:,} Inserted={retry['inserted']} Unique={retry['unique']:,}")
    print('\nT10 publish failure and recovery:',pub['status'])
    print('Rejected:',pub['failure'])
    print('Pointer before:       ',pub['before'])
    print('Pointer after failure:',pub['after_failure'])
    print('Pointer recovered:    ',pub['after_recovery'])
    print('Retry decision:',pub['retry_decision'])
    print('Published views:',len(pub['view_counts']),pub['view_counts'])
