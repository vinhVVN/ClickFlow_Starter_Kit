"""TODO TV2 / ETL07–09: read bronze batch, validate and MERGE silver.fact_events, quarantine, source_progress.
Starter interface only: intentionally fails until the owning member implements and tests it.
Use the role guide and contracts/tables.json; do not mark success for an unimplemented job.
"""
from common.config_loader import cli_args, load_config

def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    raise NotImplementedError("TV2 ETL07–09: implement and test pipelines/silver_events/clean_events.py")

if __name__ == '__main__':
    main()
