"""Create external Delta tables/views from contract. No DROP or data mutation."""
from pathlib import Path
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
import re

def main():
    a=cli_args(); c=load_config(a.config); spark=get_spark(c,'clickflow-init')
    root=c['storage']['root'].rstrip('/')
    if "'" in root or ';' in root: raise ValueError('unsafe root URI')
    sql=(Path(__file__).resolve().parents[1]/'contracts/create_tables.sql').read_text(encoding='utf-8')
    sql='\n'.join(line for line in sql.splitlines() if not line.startswith('--')).replace('${ROOT}',root)
    try:
        for statement in sql.split(';'):
            if statement.strip(): spark.sql(statement.strip())
        for db in ('bronze','silver','gold'): spark.sql('SHOW TABLES IN '+db).show(100,False)
        print('INIT complete; verify existing table schemas against contracts (IF NOT EXISTS does not migrate).')
    finally: spark.stop()
if __name__=='__main__': main()
