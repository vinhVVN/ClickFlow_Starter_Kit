"""Optional REAL local pilot: existing Cosmetics Nov archive, isolated Bronze.
Runs ETL05/06 only for one real batch, then ETL07. Never writes shared tables.
"""
import shutil
import sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import register, ingest, require
from common.silver_clean import preview, emit
from ingestion.stage_source import stage
from ingestion.source_io import digest_raw
from scripts.prepare_bronze_batch import prepare

SHA="25b03eea9020a64f97659a4cbce9d801ca81872910ce72348bfa607817539755"
BYTES=545839412
RECORDS=4635837

def main():
    a=cli_args(__doc__)
    c=load_config(a.config)
    require(c["mode"]=="local","Pilot must be isolated local only")
    original=Path.home()/"clickflow_data/2019-Nov.csv"
    require(original.is_file(),"Copy the original verified Cosmetics file to ~/clickflow_data/2019-Nov.csv")
    require(digest_raw(original)==(SHA,BYTES),"Wrong Cosmetics file or checksum; STOP")
    require(shutil.disk_usage(ROOT).free > 5_000_000_000,"Need >5 GB free for pilot headroom")
    run=ROOT/"runtime"/("etl07_real_"+a.batch_id)
    run.mkdir(parents=True,exist_ok=False)
    lake=run/"lakehouse"
    c["storage"]["root"]=lake.resolve().as_uri()
    c["catalog"]["local_db"]=str((run/"metastore_db").resolve())
    raw=lake/"source/cosmetics/2019-Nov.csv"
    raw.parent.mkdir(parents=True)
    shutil.copyfile(original,raw)
    staged=lake/"staging/cosmetics/historical"
    print("ETL07_PILOT_STAGE: scanning original month, staging only Nov 1 + invalid-time records",flush=True)
    m=stage("cosmetics",raw,staged,max_rows=50000,max_bytes=500000000,
            from_date="2019-11-01",to_date="2019-11-01",mode="historical")
    require(m["source_file_id"]==SHA and m["raw_bytes"]==BYTES and m["logical_records"]==RECORDS,
            "Real archive inventory mismatch")
    bid=next(x["batch_id"] for x in m["chunks"] if x["event_date"]=="2019-11-01")
    descriptors=prepare(staged,50000,c["storage"]["root"],raw.resolve().as_uri(),
                        staged.resolve().as_uri(),lake/"staging/_registration",batch=bid,
                        expected_source="cosmetics",expected_digest=SHA,
                        expected_raw=BYTES,expected_records=RECORDS)
    require(len(descriptors)==1,"Expected one registered pilot batch")
    print("ETL07_PILOT_BATCH "+bid,flush=True)
    spark=get_spark(c,"clickflow-etl07-real-pilot")
    try:
        spark.sparkContext.setLogLevel("WARN")
        sql=(ROOT/"contracts/create_tables.sql").read_text(encoding="utf-8")
        sql="\n".join(x for x in sql.splitlines() if not x.startswith("--")).replace("${ROOT}",c["storage"]["root"])
        for stmt in sql.split(";"):
            if stmt.strip().startswith(("CREATE DATABASE IF NOT EXISTS bronze","CREATE TABLE IF NOT EXISTS bronze.")):
                spark.sql(stmt.strip())
        register(spark,c,bid)
        bronze=ingest(spark,c,bid)
        report=preview(spark,c,[bid],"REAL_COSMETICS_LOCAL_PILOT")
        report["bronze_ingestion"]=bronze
        report["archive_sha256"]=SHA
        report["archive_raw_bytes"]=BYTES
        report["archive_logical_records"]=RECORDS
        report["staged_day"]="2019-11-01"
        emit(report,ROOT/"results/etl07/real_pilot_preview.json")
        print("ETL07_REAL_PILOT_PASS",flush=True)
    finally:
        spark.stop()
if __name__=="__main__":
    main()
