"""Submit a ClickFlow job from repo root. Requires PyYAML + configured Spark/Java."""
import argparse, os, subprocess, sys, zipfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from common.config_loader import load_config

def main():
    os.chdir(ROOT)
    p=argparse.ArgumentParser()
    p.add_argument('mode',choices=['local','cluster'])
    p.add_argument('--kafka',action='store_true')
    p.add_argument('job')
    p.add_argument('--batch-id',required=True)
    a=p.parse_args()
    import re
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,120}',a.batch_id): p.error('invalid batch-id')
    conf=ROOT/'configs'/f'{a.mode}.yaml'
    c=load_config(conf); s=c['spark']
    if c['mode']!=a.mode: p.error('config mode mismatch')
    versions={k:v for k,v in [line.split('=',1) for line in (ROOT/'configs/versions.env').read_text().splitlines() if line and not line.startswith('#')]}
    # Local keeps its existing Maven Delta pin. Cluster uses TV1's preinstalled 3.3.0 JARs.
    packages=[f"io.delta:delta-spark_{versions['SCALA_BINARY']}:{versions['DELTA_VERSION']}"] if a.mode=='local' else []
    if a.kafka: packages.append(f"org.apache.spark:spark-sql-kafka-0-10_{versions['SCALA_BINARY']}:{versions['SPARK_VERSION']}")
    job=Path(a.job).resolve()
    if not job.is_file() or ROOT not in job.parents: p.error('job must be an existing file inside repo')
    (ROOT/'runtime').mkdir(exist_ok=True)
    import tempfile
    with tempfile.TemporaryDirectory(prefix='submit_',dir=ROOT/'runtime') as tmp:
        pyfiles=Path(tmp)/'common.zip'
        with zipfile.ZipFile(pyfiles,'w',zipfile.ZIP_DEFLATED) as z:
            for file in (ROOT/'common').glob('*.py'): z.write(file,'common/'+file.name)
        submit=str(Path(os.environ['SPARK_HOME'])/'bin/spark-submit') if os.getenv('SPARK_HOME') else 'spark-submit'
        cmd=[submit,'--master',s['master'],'--driver-memory',s['driver_memory'],'--py-files',str(pyfiles),'--conf',f"spark.pyspark.python={s['python']}"]
        if packages: cmd += ['--packages',','.join(packages)]
        if a.mode=='cluster':
            if not (os.getenv('HADOOP_CONF_DIR') or os.getenv('YARN_CONF_DIR')): p.error('set HADOOP_CONF_DIR before cluster submit')
            # Client driver keeps access to local config, contracts and sibling pipeline modules.
            if s['deploy_mode'] != 'client': p.error('ClickFlow cluster jobs require client deploy mode')
            host=os.getenv('CLICKFLOW_DRIVER_HOST')
            if not host: p.error('export CLICKFLOW_DRIVER_HOST="$(tailscale ip -4)" first')
            python_version=subprocess.check_output([s['python'],'-c','import sys; print("%d.%d" % sys.version_info[:2])'],text=True).strip()
            if python_version != '%d.%d' % sys.version_info[:2]:
                p.error(f'Driver and executor Python major.minor must match: driver {sys.version_info.major}.{sys.version_info.minor}, executor {python_version}')
            cmd += ['--deploy-mode',s['deploy_mode'],'--num-executors',str(s['executor_instances']),
                    '--executor-cores',str(s['executor_cores']),'--executor-memory',s['executor_memory'],
                    '--conf',f"spark.executor.memoryOverhead={s['executor_memory_overhead']}",
                    '--conf',f"spark.pyspark.driver.python={sys.executable}",
                    '--conf',f"spark.driver.host={host}",
                    '--conf',f"spark.driver.bindAddress={host}",
                    '--conf','spark.dynamicAllocation.enabled=false',
                    '--conf',f"spark.yarn.archive={s['yarn_archive']}"]
            if s.get('event_log_enabled'):
                cmd+=['--conf','spark.eventLog.enabled=true','--conf','spark.eventLog.dir='+s['event_log_dir']]
        if a.mode == 'local':
            cmd += [
                '--deploy-mode', 'client',
                '--conf', f'spark.pyspark.driver.python={sys.executable}',
                '--conf', f'spark.pyspark.python={sys.executable}',
                '--conf', 'spark.hadoop.fs.defaultFS=file:///',
                '--conf', 'spark.eventLog.enabled=false',
            ]

        cmd+=[str(job),'--config',str(conf),'--batch-id',a.batch_id]
        print('Submitting:', ' '.join(cmd),flush=True)
        return subprocess.run(cmd,check=False).returncode
if __name__=='__main__': sys.exit(main())
