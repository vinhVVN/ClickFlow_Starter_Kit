"""TODO TV4 / ML04/11: create features by prefix, update current, labels NULL until finalized.
Starter interface only: intentionally fails until the owning member implements and tests it.
Use the role guide and contracts/tables.json; do not mark success for an unimplemented job.
"""
from common.config_loader import cli_args, load_config

def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    raise NotImplementedError("TV4 ML04/11: implement and test machine_learning/features.py")

if __name__ == '__main__':
    main()
