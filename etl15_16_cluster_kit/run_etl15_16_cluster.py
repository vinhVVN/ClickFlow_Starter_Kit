#!/usr/bin/env python3
"""Submit one isolated ETL15/16 experiment. Does not change project configs or DAGs."""
import argparse
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path

def stop(message):
    raise SystemExit('STOP: '+message)

def check_yarn():
    result = subprocess.run(['yarn','application','-list','-appStates','RUNNING,ACCEPTED'],
                            capture_output=True,text=True,timeout=90)
    print(result.stdout,flush=True)
    if result.returncode:
        stop('YARN application list failed: '+result.stderr[-1000:])
    rows = [x.strip() for x in result.stdout.splitlines() if re.match(r'\s*application_\d+_\d+\s',x)]
    total = re.search(r'Total number of applications.*?:(\s*\d+)',result.stdout)
    if not total or int(total.group(1))!=len(rows):
        stop('Cannot verify YARN applications; inspect ResourceManager')
    busy = [r for r in rows if not re.search(r'\sThrift JDBC/ODBC Server\s+SPARK\s',r)]
    if busy:
        stop('Other YARN application(s) are active. Wait for owner; never kill automatically.')

def bundle(repo, path):
    with zipfile.ZipFile(path,'w',zipfile.ZIP_DEFLATED) as archive:
        dirs = set()
        for name in ('common','pipelines','orchestration','scripts'):
            for p in sorted((repo/name).rglob('*.py')):
                if '__pycache__' in p.parts:
                    continue
                rel=p.relative_to(repo)
                for parent in list(rel.parents)[:-1]:
                    item=parent.as_posix()+'/'
                    if item not in dirs:
                        archive.writestr(item,'')
                        dirs.add(item)
                archive.write(p,rel.as_posix())

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--repo',default='.')
    p.add_argument('--reference',default='runtime/exp02_20261227T043654Z/result.json')
    p.add_argument('--executors',type=int,choices=[1,2],default=2)
    p.add_argument('--window-confirmed',action='store_true',help='TV3/TV4 writers and Airflow jobs are idle for this experiment')
    a=p.parse_args()
    if not a.window_confirmed:
        stop('Confirm a quiet window with TV3/TV4; no other Spark writers or queued DAG runs.')
    repo=Path(a.repo).resolve()
    ref=Path(a.reference)
    ref=(repo/ref).resolve() if not ref.is_absolute() else ref
    if not ref.is_file():
        stop('Missing local experiment result: '+str(ref))
    r=json.loads(ref.read_text())
    if r.get('status')!='PASS' or r.get('total_rows')!=358703 or not all(type(r.get('source_versions',{}).get(n)) is int for n in ('bronze.events','bronze.ingestion_manifest')):
        stop('Expected PASS reference with pinned versions and 358703 rows')
    job=Path(__file__).resolve().with_name('etl15_16_cluster.py')
    if not job.is_file():
        stop('Missing cluster script beside launcher')
    for file in ('common/silver_clean.py','pipelines/sessions/build_sessions.py','pipelines/gold/build_gold_analytics.py','orchestration/validate_publish.py','contracts/create_tables.sql','scripts/benchmark_ana15.py'):
        if not (repo/file).is_file():
            stop('Missing actual project code: '+file)
    # Refuse to submit an obviously old checkout; driver independently checks signatures.
    if 'route_batches' not in (repo/'pipelines/gold/build_gold_analytics.py').read_text() or 'route_batches' not in (repo/'pipelines/sessions/build_sessions.py').read_text():
        stop('ANA12 Fast V2 must be installed; no git pull or patching performed')
    import yaml
    cfg=yaml.safe_load((repo/'configs/cluster.yaml').read_text())
    if cfg['storage']['root'].rstrip('/')!='hdfs://cf-master:9000/lakehouse' or cfg['spark']['master']!='yarn' or cfg['spark']['deploy_mode']!='client':
        stop('Unexpected production storage or compute config')
    if not os.getenv('HADOOP_CONF_DIR') and not os.getenv('YARN_CONF_DIR'):
        stop('Load clickflow_env.sh / Hadoop environment first')
    host=os.getenv('CLICKFLOW_DRIVER_HOST')
    if host!='100.102.28.29':
        stop('Run on cf-master; export CLICKFLOW_DRIVER_HOST=100.102.28.29')
    scfg=cfg['spark']
    interpre=scfg['python']
    if not Path(interpre).is_file():
        stop('Configured Python not found: '+interpre)
    spark_submit=str(Path(os.environ['SPARK_HOME'])/'bin/spark-submit') if os.getenv('SPARK_HOME') else shutil.which('spark-submit')
    if not spark_submit or not Path(spark_submit).is_file():
        stop('spark-submit not found')
    runtime=repo/'runtime'; runtime.mkdir(exist_ok=True)
    logs=repo/'results/etl15_16'; logs.mkdir(parents=True,exist_ok=True)
    with (runtime/'.etl15_16_cluster.lock').open('a') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            stop('Another ETL15/16 cluster launcher is active')
        check_yarn()
        run='exp02_yarn_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'_'+uuid.uuid4().hex[:8]
        out=runtime/run
        root='hdfs://cf-master:9000/lakehouse/_etl15_16_sandbox/'+run
        # Reserve ONLY the random sandbox path; mkdir without -p fails on a collision.
        subprocess.run(['hdfs','dfs','-mkdir','-p',root.rsplit('/',1)[0]],check=True,timeout=90)
        subprocess.run(['hdfs','dfs','-mkdir',root],check=True,timeout=90)
        logpath=logs/(run+'.log')
        (logs/'cluster_run_id.txt').write_text(run+'\n')
        with tempfile.TemporaryDirectory(prefix='exp02_bundle_',dir=runtime) as tmp:
            z=Path(tmp)/'exp02_modules.zip'
            bundle(repo,z)
            conf={
                'spark.pyspark.python':interpre,'spark.pyspark.driver.python':sys.executable,
                'spark.driver.host':host,'spark.driver.bindAddress':host,
                'spark.executor.memoryOverhead':'384m','spark.dynamicAllocation.enabled':'false',
                'spark.yarn.archive':scfg['yarn_archive'],
                'spark.eventLog.enabled':'true','spark.eventLog.dir':scfg['event_log_dir'],
                'spark.sql.catalogImplementation':'in-memory','spark.hadoop.hive.metastore.uris':'',
                'spark.sql.warehouse.dir':root+'/warehouse',
                'spark.sql.shuffle.partitions':'4','spark.sql.ui.retainedExecutions':'1000',
                'spark.ui.retainedJobs':'2000','spark.ui.retainedStages':'4000',
                'spark.scheduler.minRegisteredResourcesRatio':'1.0',
            }
            cmd=[spark_submit,'--master','yarn','--deploy-mode','client','--driver-memory','1536m',
                 '--num-executors',str(a.executors),'--executor-cores','1','--executor-memory','1024m','--py-files',str(z)]
            for key,val in conf.items():
                cmd+=['--conf',key+'='+val]
            cmd += [str(job),'--repo',str(repo),'--out',str(out),'--run-id',run,'--reference',str(ref)]
            env=dict(os.environ,CLICKFLOW_EXP02_YARN_RUN=run,PYTHONUNBUFFERED='1')
            print('RUN_ID:',run,'\nLOG:',logpath,'\nHDFS:',root,flush=True)
            with logpath.open('x',encoding='utf-8') as log:
                log.write('SUBMIT '+json.dumps(cmd)+'\n'); log.flush()
                with subprocess.Popen(cmd,cwd=repo,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,errors='replace',bufsize=1) as proc:
                    for line in proc.stdout:
                        log.write(line); log.flush()
                        print(line,end='',flush=True)
                    rc=proc.wait()
            result=out/'result.json'
            if rc!=0 or not result.is_file():
                stop(f'Application did not finish successfully (exit={rc}); see {logpath}')
            summary=json.loads(result.read_text())
            if summary.get('status')!='PASS' or not any(line.startswith('ETL15_16_CLUSTER_SANDBOX_PASS ') for line in logpath.open()):
                stop('No application-level PASS; inspect logs')
            print('RUN_COMPLETE',run,summary.get('app_id'),flush=True)
            if not summary.get('multi_node_executors'):
                print('NOTE: YARN ran tasks on only one executor host; do not claim multi-node benchmark.',flush=True)
            if not summary.get('benchmark_metrics_complete'):
                print('NOTE: benchmark metrics incomplete; inspect result.json.',flush=True)
if __name__=='__main__':
    main()
