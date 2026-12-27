"""Run T11/T12 oracles and real Delta retry/freshness on local or YARN sandbox."""
import importlib.util
import json
from pathlib import Path
import unittest
from datetime import datetime, timezone

from common.config_loader import cli_args, load_config
from common.spark_session import get_spark


def main():
    args = cli_args(__doc__)
    cfg = load_config(args.config)
    root = Path(__file__).resolve().parents[2]
    output = root / "results/ml15_ml16" / args.batch_id
    output.mkdir(parents=True, exist_ok=True)
    spark = get_spark(cfg, "clickflow-ml16-fixtures")
    try:
        suite = unittest.TestSuite()
        for name in ("test_ml16_cluster_acceptance", "test_ml16_delta_acceptance"):
            spec = importlib.util.spec_from_file_location(name, root / "tests/integration" / (name + ".py"))
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            if hasattr(module, "ML16DeltaAcceptanceTests"):
                module.ML16DeltaAcceptanceTests.fixture_root = cfg["storage"]["root"].rstrip("/") + "/_smoke/ml16/" + args.batch_id
            suite.addTests(unittest.defaultTestLoader.loadTestsFromModule(module))
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        report = {"scope": "synthetic_fixture_only", "timestamp": datetime.now(timezone.utc).isoformat(),
                  "status": "PASS" if result.wasSuccessful() else "FAIL", "tests": result.testsRun,
                  "failures": len(result.failures), "errors": len(result.errors),
                  "application_id": spark.sparkContext.applicationId, "master": spark.sparkContext.master,
                  "spark": spark.version, "batch_id": args.batch_id}
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        (output / f"fixtures_{stamp}.json").write_text(json.dumps(report, indent=2) + "\n")
        return 0 if result.wasSuccessful() else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
