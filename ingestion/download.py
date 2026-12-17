"""TODO TV2 / ETL01/05: download verified selected archives and record source manifest; never overwrite silently.
Starter interface only: intentionally fails until the owning member implements and tests it.
Use the role guide and contracts/tables.json; do not mark success for an unimplemented job.
"""
from common.config_loader import cli_args, load_config

def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    raise NotImplementedError("TV2 ETL01/05: implement and test ingestion/download.py")

if __name__ == '__main__':
    main()
