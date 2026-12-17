"""TODO TV3 / ANA04–06/12: read fact_events, affected session keys, merge session/product entities.
Starter interface only: intentionally fails until the owning member implements and tests it.
Use the role guide and contracts/tables.json; do not mark success for an unimplemented job.
"""
from common.config_loader import cli_args, load_config

def main():
    args = cli_args(__doc__)
    config = load_config(args.config)
    raise NotImplementedError("TV3 ANA04–06/12: implement and test pipelines/sessions/build_sessions.py")

if __name__ == '__main__':
    main()
