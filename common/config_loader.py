import argparse
import re
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]

def load_config(path):
    import yaml
    with open(path, encoding='utf-8') as f: cfg = yaml.safe_load(f)
    mode = cfg['mode']
    if mode not in ('local','cluster'): raise ValueError('invalid mode')
    if cfg['project']['contract_version'] != '1.0': raise ValueError('unexpected contract')
    if mode == 'local':
        if not cfg['spark']['master'].startswith('local'): raise ValueError('local master expected')
        cfg['storage']['root'] = Path(cfg['storage']['root']).resolve().as_uri()
        cfg['catalog']['local_db'] = str(Path(cfg['catalog']['local_db']).resolve())
    elif cfg['spark']['master'] != 'yarn' or not cfg['storage']['root'].startswith('hdfs://'):
        raise ValueError('cluster must use YARN/HDFS')
    return cfg

def cli_args(description=None):
    p=argparse.ArgumentParser(description=description)
    p.add_argument('--config', required=True)
    p.add_argument('--batch-id', required=True)
    a=p.parse_args()
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,120}',a.batch_id): p.error('invalid batch-id')
    return a
