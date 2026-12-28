#!/usr/bin/env python3
"""ETL15/16 on YARN, with a fresh HDFS sandbox and an in-memory catalog.
Reads only the committed November 1–3 Bronze snapshot; never uses the production catalog.
"""
import argparse, csv, hashlib, inspect, json, os, re, subprocess, sys, time
from pathlib import Path
from urllib.parse import urlparse, unquote
from datetime import datetime, timezone

p=argparse.ArgumentParser()
p.add_argument('--repo', required=True)
p.add_argument('--out', required=True)
p.add_argument('--run-id', required=True)
p.add_argument('--reference', required=True)
p.add_argument('--shuffle-partitions', type=int, default=4)
a=p.parse_args()
repo=Path(a.repo).resolve(); out=Path(a.out).resolve()
if not re.fullmatch(r'exp02_yarn_[0-9]{8}T[0-9]{6}Z_[a-f0-9]{8}',a.run_id):
    raise SystemExit('STOP: invalid sandbox run ID')
reference=json.loads(Path(a.reference).read_text())
if reference.get('status')!='PASS' or reference.get('total_rows')!=358703 or reference.get('history_rows')!=232674 or reference.get('new_rows')!=126029:
    raise SystemExit('STOP: reference must be the completed EXP02 local result')
for name in ('bronze.events','bronze.ingestion_manifest'):
    if type(reference.get('source_versions',{}).get(name)) is not int:
        raise SystemExit('STOP: no pinned source Delta version in reference')
if not 2<=a.shuffle_partitions<=24:
    raise SystemExit('STOP: shuffle partitions must be between 2 and 24')
if out.exists(): raise SystemExit('STOP: choose a new output directory')
out.mkdir(parents=True); sys.path.insert(0,str(repo))
from pyspark.sql import SparkSession, functions as F
from common.silver_clean import classify, split
from pipelines.sessions.build_sessions import build_sessions
from pipelines.gold.build_gold_analytics import stage_business, run_ana12
from orchestration.validate_publish import audit_gold, verify_views, pointer_action, pointer, KEYS
if 'route_batches' not in inspect.signature(run_ana12).parameters or 'route_batches' not in inspect.signature(build_sessions).parameters:
    raise SystemExit('STOP: ANA12 V2 patch not installed in this checkout')
root='hdfs://cf-master:9000/lakehouse/_etl15_16_sandbox/'+a.run_id
if os.environ.get('CLICKFLOW_EXP02_YARN_RUN')!=a.run_id:
    raise SystemExit('STOP: use run_etl15_16_cluster.py')
s= (SparkSession.builder.appName('clickflow-exp02-etl16-yarn-'+a.run_id)
    .config('spark.sql.catalogImplementation','in-memory')
    .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
    .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
    .config('spark.sql.warehouse.dir',root+'/warehouse')
    .config('spark.hadoop.hive.metastore.uris','')
    .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions',str(a.shuffle_partitions))
    .config('spark.sql.adaptive.enabled','true').getOrCreate())
sc=s.sparkContext
cfg={'mode':'cluster','storage':{'root':root},'spark':{'master':'yarn','deploy_mode':'client'},'project':{'timezone':'UTC'},'analytics':{'strict_order':True,'session_timeout_minutes':30,'minimum_viewed_pairs':100}}
SIL=['silver.fact_events','silver.fact_sessions','silver.fact_session_products','silver.dim_products']
GOLD=['gold.'+x for x in KEYS]
TABLES=SIL+GOLD
report={'scope':'YARN_SANDBOX_FROM_COMMITTED_BRONZE','app_id':sc.applicationId,'master':sc.master,'root':root,'shuffle_partitions':a.shuffle_partitions,'run_id':a.run_id,'reference':str(Path(a.reference).resolve()),'started_utc':datetime.now(timezone.utc).isoformat(),'benchmark':{},'tests':{}}

def emit(marker, v): print(marker+' '+json.dumps(v,default=str,sort_keys=True),flush=True)
def save(): (out/'result.json').write_text(json.dumps(report,indent=2,default=str)+'\n')
def check(ok, msg):
    if not ok: raise RuntimeError(msg)
def loc(n): return root+'/tables/'+n.replace('.','/')
def write(n,df,mode='overwrite'):
    check(n in TABLES+['silver.source_progress','silver.quarantine_events'],'not allowed: '+n)
    df.select(*s.table(n).columns).write.format('delta').mode(mode).save(loc(n))
def sandbox_parquet(df,key):
    check(re.fullmatch(r'[A-Za-z0-9_]+',key) is not None,'Unsafe snapshot name')
    path=root+'/snapshots/'+key
    df.write.mode('error').parquet(path)
    return s.read.parquet(path)
def compare(x,y,exclude=()):
    cols=[c for c in x.columns if c not in exclude]; x=x.select(*cols); y=y.select(*cols)
    return x.exceptAll(y).count()+y.exceptAll(x).count()
def merge_insert(n,df):
    check(n in ('silver.fact_events','silver.quarantine_events'),'unsafe MERGE')
    df.select(*s.table(n).columns).createOrReplaceTempView('exp02_updates')
    try:
        s.sql(f'MERGE INTO {n} t USING exp02_updates u ON t.event_id=u.event_id WHEN NOT MATCHED THEN INSERT *').collect()
    finally: s.catalog.dropTempView('exp02_updates')
def stage_metrics(group):
    try:
        from scripts.benchmark_ana15 import metrics
        return metrics(sc,group)
    except Exception as e:
        return {'metrics_unavailable':str(e)[:250]}
def timed(label,fn):
    sc.setJobGroup(label,label); t=time.perf_counter()
    try: fn()
    finally: elapsed=time.perf_counter()-t; sc.clearJobGroup() if hasattr(sc,'clearJobGroup') else sc.setLocalProperty('spark.jobGroup.id',None)
    return {'seconds':round(elapsed,3),**stage_metrics(label)}
def progress(end):
    write('silver.source_progress',s.sql(f"SELECT 'cosmetics' source_id, TIMESTAMP'2019-11-01 00:00:00' coverage_start, TIMESTAMP'{end} 00:00:00' complete_through, TIMESTAMP'2026-01-01 00:00:00' updated_at"))
def read_pinned(n):
    path='hdfs://cf-master:9000/lakehouse/tables/'+n.replace('.','/')
    check(n in ('bronze.events','bronze.ingestion_manifest'),'Unexpected production read')
    v=reference['source_versions'][n]
    report.setdefault('source_versions',{})[n]=v
    return s.read.format('delta').option('versionAsOf',v).load(path)
def compact_snapshot(n,key,run=None):
    d=s.table(n); d=d.where(F.col('run_id')==run) if run else d
    return sandbox_parquet(d,key)

try:
    check(sc.master=='yarn' and sc.getConf().get('spark.submit.deployMode')=='client','UNSAFE MASTER')
    check(s.conf.get('spark.sql.catalogImplementation')=='in-memory','UNSAFE CATALOG')
    external=s._jsparkSession.sharedState().externalCatalog().unwrapped().getClass().getName()
    check(external.endswith('.InMemoryCatalog'),'UNSAFE EXTERNAL CATALOG: '+external)
    check(not (sc._jsc.hadoopConfiguration().get('hive.metastore.uris') or '').strip(),'Shared Hive metastore configured')
    def sandbox_path(uri):
        u=urlparse(uri)
        check(u.scheme=='hdfs' and u.netloc=='cf-master:9000' and not u.query and not u.fragment,'Not expected HDFS URI: '+uri)
        check(u.path.startswith(urlparse(root).path+'/') or u.path==urlparse(root).path,'Path outside sandbox: '+uri)
        return u.path.rstrip('/')
    check(sandbox_path(s.conf.get('spark.sql.warehouse.dir'))==sandbox_path(root+'/warehouse'),'UNSAFE WAREHOUSE')
    hconf=sc._jsc.hadoopConfiguration()
    jpath=s._jvm.org.apache.hadoop.fs.Path(root)
    fs=jpath.getFileSystem(hconf)
    check(fs.exists(jpath),'Sandbox not reserved by launcher')
    # Spark can create its default warehouse during session initialization. No other pre-existing data is allowed.
    check(all(x.getPath().getName()=='warehouse' for x in fs.listStatus(jpath)),'Sandbox is not fresh; refuse to overwrite')
    check(not s.catalog.databaseExists('bronze') and not s.catalog.databaseExists('silver') and not s.catalog.databaseExists('gold'),'Existing catalog databases; refuse to run')
    report['spark_config']={k:sc.getConf().get(k,'unknown') for k in ('spark.driver.memory','spark.executor.instances','spark.executor.memory','spark.executor.cores','spark.executor.memoryOverhead','spark.dynamicAllocation.enabled')}
    emit('ETL15_16_ISOLATION',{'app_id':sc.applicationId,'master':sc.master,'catalog':external,'root':root,'warehouse':s.conf.get('spark.sql.warehouse.dir'),'production_reads':['bronze.events','bronze.ingestion_manifest'],'reserved_replay_used':False})
    report['git_commit']=subprocess.check_output(['git','-C',str(repo),'rev-parse','HEAD'],text=True).strip()
    report['source_sha256']={n:hashlib.sha256((repo/n).read_bytes()).hexdigest() for n in ['common/silver_clean.py','pipelines/sessions/build_sessions.py','pipelines/gold/build_gold_analytics.py','orchestration/validate_publish.py']}
    report['same_source_code_as_local']={n: v==reference.get('source_sha256',{}).get(n) for n,v in report['source_sha256'].items()}
    sc.setLogLevel('WARN')
    ddl=(repo/'contracts/create_tables.sql').read_text(); ddl='\n'.join(l for l in ddl.splitlines() if not l.lstrip().startswith('--'))
    allowed=set(TABLES+['bronze.ingestion_manifest','silver.source_progress','silver.quarantine_events','gold.publish_state']+['gold.v_'+k for k in KEYS])
    for stmt in ddl.replace('${ROOT}',root).split(';'):
        stmt=stmt.strip(); m=re.match(r'CREATE (?:TABLE|VIEW) IF NOT EXISTS ([\w.]+)',stmt,re.I)
        if stmt in ('CREATE DATABASE IF NOT EXISTS bronze','CREATE DATABASE IF NOT EXISTS silver','CREATE DATABASE IF NOT EXISTS gold'):
            db=stmt.split()[-1]
            s.sql(f"CREATE DATABASE {db} LOCATION '{root}/warehouse/{db}.db'")
        elif m and m.group(1) in allowed:
            name=m.group(1)
            if 'CREATE TABLE' in stmt.upper():
                locations=re.findall(r"LOCATION\s+'([^']+)'",stmt,re.I)
                check(locations==[loc(name)],'Unsafe DDL location: '+name)
            s.sql(stmt)
    for n in allowed-set('gold.v_'+k for k in KEYS):
        check(sandbox_path(s.sql('DESCRIBE DETAIL '+n).first().location)==sandbox_path(loc(n)),'Wrong table location '+n)
    # November 1-3 only: historical data, never reserved dates. Snapshot pinned once.
    m=read_pinned('bronze.ingestion_manifest').where("source_id='cosmetics' AND event_date >= DATE'2019-11-01' AND event_date < DATE'2019-11-04' AND status IN ('SILVER_READY','PUBLISHED')")
    mr=m.select('batch_id','event_date','record_count').collect()
    check({str(r.event_date) for r in mr}=={'2019-11-01','2019-11-02','2019-11-03'},'Missing baseline/day manifest')
    ids=sorted(r.batch_id for r in mr)
    check(len(ids)==len(set(ids)) and set(ids)==set(reference['batches']),'Sample batches differ from local reference')
    check(all(re.fullmatch(r'b_[a-f0-9]{64}',b) for b in ids),'Invalid batch ID')
    ids=list(reference['batches'])
    newset={r.batch_id for r in mr if str(r.event_date)=='2019-11-03'}
    newids=[x for x in ids if x in newset]; oldids=[x for x in ids if x not in newset]
    raw=sandbox_parquet(read_pinned('bronze.events').where(F.col('batch_id').isin(ids) & (F.col('source_id')=='cosmetics')), 'input_bronze')
    check(raw.where(~F.col('event_time').substr(1,10).isin('2019-11-01','2019-11-02','2019-11-03') | F.col('event_time').isNull()).limit(1).count()==0,'Source outside November sample')
    actual={r.batch_id:r['count'] for r in raw.groupBy('batch_id').count().collect()}
    check(actual=={r.batch_id:r.record_count for r in mr},'Bronze sample count mismatch')
    n=sum(actual.values()); oldn=sum(actual[i] for i in oldids); newn=sum(actual[i] for i in newids)
    check((oldn,newn,n)==(232674,126029,358703),'Sample sizes differ from local benchmark')
    input_bytes=fs.getContentSummary(s._jvm.org.apache.hadoop.fs.Path(root+'/snapshots/input_bronze')).getLength()
    report.update(history_rows=oldn,new_rows=newn,total_rows=n,batches=ids,hdfs_input_parquet_bytes=input_bytes,driver_memory=sc.getConf().get('spark.driver.memory','unknown'),spark_version=s.version,measurement_order=['full','incremental']); emit('EXP02_INPUT',report); save()
    manifest = s.table('bronze.ingestion_manifest')
    m.select(*manifest.columns).write.format('delta').mode('append').save(
        loc('bronze.ingestion_manifest')
    )
    sandbox_manifest = s.table('bronze.ingestion_manifest')
    check(sandbox_manifest.count() == len(ids), 'Sandbox manifest count mismatch')
    check({r.batch_id for r in sandbox_manifest.select('batch_id').collect()} == set(ids),
          'Sandbox manifest batch mismatch')
    emit('ETL15_16_MANIFEST_READY', {
        'batches': len(ids),
        'location': loc('bronze.ingestion_manifest')
    })
    before=raw.where(F.col('batch_id').isin(oldids)); incoming=raw.where(F.col('batch_id').isin(newids))
    base, bad=split(classify(before)); check(bad.count()==0,'baseline must be clean'); write('silver.fact_events',base)
    progress('2019-11-03'); old=oldids[0]; anchor=newids[0]
    build_sessions(s,old,config=cfg,incremental=False); stage_business(s,old,config=cfg)
    oldcounts=audit_gold(s,old,oldn)
    s.sql(f"INSERT INTO gold.publish_state VALUES ('business','{old}',current_timestamp())")
    verify_views(s,old,oldcounts)
    basecopies={k:compact_snapshot(k,'baseline_'+k.replace('.','_')) for k in SIL}
    progress('2019-11-04')
    def full():
        good,bad=split(classify(raw)); check(bad.count()==0,'full rejected rows'); write('silver.fact_events',good)
        build_sessions(s,anchor,config=cfg,incremental=False); stage_business(s,anchor,config=cfg); audit_gold(s,anchor,n)
    def incremental():
        good,bad=split(classify(incoming)); check(bad.count()==0,'incremental rejected rows'); merge_insert('silver.fact_events',good)
        run_ana12(s,anchor,config=cfg,route_batches=newids); audit_gold(s,anchor,n)
    emit('EXP02_START',{'mode':'full'})
    s.catalog.clearCache(); report['benchmark']['full']=timed('EXP02_FULL',full); emit('EXP02_FULL',report['benchmark']['full']); save()
    fullcopies={k:compact_snapshot(k,'full_'+k.replace('.','_'),anchor if k in GOLD else None) for k in TABLES}
    # Reset only isolated Silver. Production paths never used for writes.
    for k,v in basecopies.items(): write(k,v)
    # Same starting Gold state: remove full candidate only from isolated HDFS sandbox.
    for k in GOLD: s.sql(f"DELETE FROM {k} WHERE run_id='{anchor}'")
    emit('EXP02_START',{'mode':'incremental'})
    s.catalog.clearCache(); report['benchmark']['incremental']=timed('EXP02_INCREMENTAL',incremental); emit('EXP02_INCREMENTAL',report['benchmark']['incremental']); save()
    parity=[]
    for k,v in fullcopies.items():
        d=s.table(k); d=d.where(F.col('run_id')==anchor) if k in GOLD else d
        diff=compare(v,d,('updated_batch_id',)); parity.append({'table':k,'full_rows':v.count(),'incremental_rows':d.count(),'different_rows':diff}); check(diff==0,'EXP02 mismatch '+k)
    report['parity']=parity; emit('EXP02_PARITY',parity); save()
    # T15: same incremental batch Silver MERGE; check exact result against reference.
    good,_=split(classify(incoming)); before_count=s.table('silver.fact_events').count(); merge_insert('silver.fact_events',good)
    after=s.table('silver.fact_events'); check(after.count()==before_count and after.select('event_id').distinct().count()==before_count and compare(fullcopies['silver.fact_events'],after)==0,'T15 retry mismatch')
    report['tests']['T15_silver_merge']={'before':before_count,'after':after.count(),'inserted':0,'unique':before_count,'status':'PASS'}; emit('T15_RETRY',report['tests']['T15_silver_merge']); save()
    # T06: actual classifier on isolated synthetic invalid rows, no fixture enters actual sample.
    rows=[('bad-time','view','101','1','demo','10','1','s1',None),('2019-11-03 11:00:00 UTC','unsupported','101','1','demo','10','1','s2',None),('2019-11-03 11:01:00 UTC','view','bad','1','demo','10','1','s3',None),('2019-11-03 11:02:00 UTC','cart','101','1','demo','-9','1','s4',None),('2019-11-03 11:03:00 UTC','view','101','1',None,'10','1',None,None),('2019-11-03 11:04:00 UTC','view','101','1','demo','10',None,None,'malformed')]
    schema='event_time string,event_type string,product_id string,category_id string,brand string,price string,user_id string,user_session string,source_error string'
    fixture=(s.createDataFrame(rows,schema).withColumn('source_id',F.lit('cosmetics')).withColumn('category_code',F.lit(None).cast('string')).withColumn('event_id',F.sha2(F.concat_ws('|',F.col('event_time'),F.col('event_type')),256)).withColumn('batch_id',F.lit('exp02_fixture')).withColumn('ingested_at',F.current_timestamp()).withColumn('raw_payload',F.lit(None).cast('string')))
    c=classify(fixture); v,q=split(c); expected=4; check(v.count()==2 and q.count()==expected,'T06 count mismatch')
    for reason in ('INVALID_EVENT_TIME','INVALID_EVENT_TYPE','INVALID_PRODUCT_ID','SOURCE_STRUCTURE_ERROR'):
        check(q.where(F.col('reason').contains(reason)).count()==1,'Missing T06 reason '+reason)
    D=c.select('event_time','event_type','product_id','price','brand','_reason','_price','_price_valid','_brand','_session_missing'); D.show(truncate=False)
    check(v.where("price_valid=false AND price IS NULL").count()==1 and v.where("brand='unknown' AND session_missing").count()==1,'T06 valid normalization mismatch')
    q=q.withColumn('observed_at',F.current_timestamp()); merge_insert('silver.quarantine_events',q); merge_insert('silver.quarantine_events',q)
    check(s.table('silver.quarantine_events').count()==expected,'T06 quarantine retry mismatch')
    report['tests']['T06']={'input':6,'valid':2,'quarantine':4,'quarantine_after_retry':4,'rows':[r.asDict() for r in D.collect()],'status':'PASS'}; emit('T06_RESULT',report['tests']['T06']); save()
    # T10: intentional corruption in *sandbox* candidate. Execute actual audit guard and view checks.
    goodhour=compact_snapshot('gold.hourly_behavior','candidate_hourly',anchor)
    verify_views(s,old,oldcounts); check(pointer(s)==old,'old pointer missing')
    s.sql(f"UPDATE gold.hourly_behavior SET event_count=event_count+1 WHERE run_id='{anchor}'")
    try: audit_gold(s,anchor,n)
    except RuntimeError as e:
        check('Gold hourly events differ from full Silver' in str(e),'Unexpected audit failure: '+str(e)); failure=str(e)
    else: raise RuntimeError('T10 broken candidate was accepted')
    verify_views(s,old,oldcounts); check(pointer(s)==old,'pointer switched on failure')
    emit('T10_BLOCKED',{'reason':failure,'pointer_before':old,'pointer_after_failure':pointer(s)})
    goodhour.write.format('delta').mode('overwrite').option('replaceWhere',f"run_id = '{anchor}'").save(loc('gold.hourly_behavior'))
    counts=audit_gold(s,anchor,n); check(pointer_action(pointer(s),anchor,[old])=='ADVANCE','bad publish decision')
    s.sql(f"UPDATE gold.publish_state SET run_id='{anchor}', published_at=current_timestamp() WHERE stream_name='business' AND run_id='{old}'")
    verify_views(s,anchor,counts); check(pointer(s)==anchor and pointer_action(pointer(s),anchor,[old])=='ALREADY_PUBLISHED','bad retry decision')
    report['tests']['T10']={'failure':failure,'before':old,'after_failure':old,'after_recovery':anchor,'view_counts':counts,'retry_decision':'ALREADY_PUBLISHED','status':'PASS'}; emit('T10_RESULT',report['tests']['T10'])
    executors=sc._jsc.sc().statusStore().executorList(False)
    report['executors']=[{'id':str(executors.apply(i).id()),'host':str(executors.apply(i).hostPort()),'tasks':int(executors.apply(i).totalTasks())} for i in range(executors.size())]
    hosts=sorted({e['host'].rsplit(':',1)[0] for e in report['executors'] if e['id']!='driver' and e['tasks']>0})
    check(hosts,'No YARN executor tasks recorded')
    report['executor_hosts']=hosts
    report['multi_node_executors']=len(hosts)>=2
    report['benchmark_metrics_complete']=all(all(k in m for k in ('inputBytes','shuffleReadBytes','shuffleWriteBytes','diskBytesSpilled')) for m in report['benchmark'].values())
    emit('EXP02_EXECUTORS',{'app_id':sc.applicationId,'hosts':hosts,'executors':report['executors'],'multi_node_executors':report['multi_node_executors']})
    with (out/'benchmark.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=['mode','seconds','inputBytes','shuffleReadBytes','shuffleWriteBytes','diskBytesSpilled','history_rows','new_rows','total_rows','app_id']); w.writeheader()
        for mode,metrics in report['benchmark'].items(): w.writerow({k:v for k,v in dict(mode=mode,**metrics,history_rows=oldn,new_rows=newn,total_rows=n,app_id=sc.applicationId).items() if k in w.fieldnames})
    report['status']='PASS'
    save()
    emit('ETL15_16_CLUSTER_SANDBOX_PASS',{'result':str(out/'result.json'),'app_id':sc.applicationId,'metrics_complete':report['benchmark_metrics_complete'],'multi_node_executors':report['multi_node_executors']})
except Exception as e:
    report['status']='FAIL'; report['error']=str(e); emit('ETL15_16_SANDBOX_FAIL',{'error':str(e)}); raise
finally:
    save(); s.stop()
