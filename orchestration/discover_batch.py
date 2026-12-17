"""TODO TV2 / ETL11/12: select next verified prepared/failed batch; return structured metadata to DAG.
Starter interface only: intentionally fails until the owning member implements and tests it.
Use the role guide and contracts/tables.json; do not mark success for an unimplemented job.
"""
from common.config_loader import cli_args, load_config

def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    raise NotImplementedError("TV2 ETL11/12: implement and test orchestration/discover_batch.py")

if __name__ == '__main__':
    main()
