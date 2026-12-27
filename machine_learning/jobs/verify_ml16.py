"""Read-only ML16 cluster audit. Missing lineage/retry evidence is BLOCKED, never PASS.

submit.sh cluster machine_learning/jobs/verify_ml16.py --batch-id <audit_id>
Optional operator evidence: results/ml15_ml16/<audit_id>/lineage.json (see runbook).
No table writes, training, model activation, or retry writes happen in this job.
"""

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import subprocess
import sys

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from common.config_loader import load_config
from common.spark_session import get_spark
from machine_learning.acceptance import assert_same_rows, audit_temporal_labels, compare_metrics, sql_confusion
from machine_learning.config import SOURCE_ID, FEATURE_COLUMNS
from machine_learning.model import evaluate_epp_model, evaluate_constant_baseline, score_epp_model, validate_training_splits
from machine_learning.registry import epp_feature_schema_hash
from machine_learning.validation import validate_features, validate_predictions

ROOT = Path(__file__).resolve().parents[2]
TABLES = ("silver.fact_events", "silver.fact_sessions", "silver.source_progress",
          "gold.purchase_features", "gold.purchase_predictions", "gold.model_registry", "gold.ml_evaluation")
EXPECTED = {
    "T13_features": "Unique current feature/session; Cosmetics T=5; valid split/label; no NaN/Infinity",
    "T13_predictions": "Complete current features; unique keys; matching metadata/model; valid probability/threshold; fresh scores",
    "T11_T12_temporal_labels": "Exactly T prefix events at cutoff; no prior purchase/tie; split/coverage/labels agree with Silver",
    "ML13_metrics_same_snapshot": "Original reviewed training feature version; counts exact; metrics/nulls match within 1e-6",
    "T13_retry": "New prediction commit, unchanged inputs/model, identical keys/scores/batch except scored_at",
    "snapshot_stable": "All pinned table identities and versions unchanged during audit",
}


class Blocked(RuntimeError):
    pass


def table_snapshot(spark, table):
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    if detail.format != "delta":
        raise ValueError(f"{table} không phải Delta")
    history = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    return {"location": detail.location, "version": history.version, "id": detail.id,
            "engine_info": history.asDict().get("engineInfo")}


def read_snapshot(spark, meta):
    return spark.read.format("delta").option("versionAsOf", meta["version"]).load(meta["location"])


def run_audit(spark, config, report, lineage):
    policy, t = config["ml"]["policy_version"], int(config["ml"]["observation_events"])
    if (config["ml"]["source_id"], policy, t) != (SOURCE_ID, "epp_v4_cosmetics_t05", 5):
        raise ValueError("ML16 scope phải là Cosmetics/f14/T=5")
    snapshots = {table: table_snapshot(spark, table) for table in TABLES}
    report["snapshots"] = snapshots
    frames = {table: read_snapshot(spark, meta) for table, meta in snapshots.items()}
    contract = json.loads((ROOT / "contracts/tables.json").read_text())["tables"]
    for table in TABLES:
        if table.startswith("gold."):
            expected = [(c["name"], c["type"].lower()) for c in contract[table]["columns"]]
            if frames[table].dtypes != expected:
                raise ValueError("Schema khác machine contract: " + table)

    def check(name, fn):
        try:
            value = fn()
            result = {"name": name, "status": "PASS", "actual": value}
        except Blocked as exc:
            result = {"name": name, "status": "BLOCKED", "reason": str(exc)}
        except Exception as exc:
            result = {"name": name, "status": "FAIL", "error_type": type(exc).__name__, "reason": str(exc)[:1000]}
        result["expected"] = EXPECTED[name]
        report["checks"].append(result)
        print("ML16_CHECK " + json.dumps(result, default=str), flush=True)
        return result["status"] == "PASS"

    features = frames["gold.purchase_features"].filter(
        (F.col("source_id") == SOURCE_ID) & (F.col("policy_version") == policy) & F.col("is_current"))
    active = frames["gold.model_registry"].filter(
        (F.col("source_id") == SOURCE_ID) & (F.col("policy_version") == policy) & (F.col("status") == "ACTIVE"))
    rows = active.limit(2).collect()
    if len(rows) != 1:
        raise ValueError("Cần đúng một ACTIVE/source/policy")
    meta = rows[0].asDict()
    report["model"] = meta
    version, threshold = meta["model_version"], meta["threshold"]
    if threshold is None or not math.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError("Registry threshold không hợp lệ")
    if meta["feature_schema_hash"] != epp_feature_schema_hash(t):
        raise ValueError("Registry feature schema hash không khớp")
    if frames["gold.model_registry"].filter(F.col("model_version") == version).count() != 1:
        raise ValueError("Registry trùng model_version")
    model = PipelineModel.load(meta["model_uri"])
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.classification import RandomForestClassificationModel
    if (len(model.stages) != 2 or not isinstance(model.stages[0], VectorAssembler)
            or not isinstance(model.stages[1], RandomForestClassificationModel)
            or model.stages[0].getInputCols() != list(FEATURE_COLUMNS)
            or model.stages[1].numFeatures != len(FEATURE_COLUMNS)):
        raise ValueError("Artifact không khớp Pipeline EPP f14/RF; không được chứa label/future features")
    report["checks"].append({"name": "T13_registry_artifact", "status": "PASS", "actual": version,
                             "expected": "One ACTIVE/source/policy, valid threshold/hash, loadable f14/RF artifact"})
    if features.limit(1).count() == 0:
        raise ValueError("Current features rỗng")
    check("T13_features", lambda: validate_features(features, t))
    predictions_all = frames["gold.purchase_predictions"].filter(F.col("model_version") == version)
    # Historical inactive observations may remain physically; duplicate keys are never allowed.
    if predictions_all.groupBy("feature_id", "model_version").count().filter("count > 1").limit(1).count():
        raise ValueError("Prediction physical key bị trùng")
    if predictions_all.filter(F.col("feature_id").isNull()).limit(1).count():
        raise ValueError("Prediction physical key NULL")
    if predictions_all.select("feature_id").join(frames["gold.purchase_features"].select("feature_id"),
                                                  "feature_id", "left_anti").limit(1).count():
        raise ValueError("Prediction orphan feature")
    predictions = predictions_all.join(features.select("feature_id"), "feature_id", "left_semi")
    check("T13_predictions", lambda: validate_predictions(
        predictions, features, version, threshold=threshold, require_complete=True, require_fresh=True))
    check("T11_T12_temporal_labels", lambda: audit_temporal_labels(
        features, frames["silver.fact_events"], frames["silver.fact_sessions"], frames["silver.source_progress"], t))

    def metrics():
        if not lineage or lineage.get("model_version") != version:
            raise Blocked("Thiếu lineage.json đúng model_version; không suy đoán training snapshot")
        if not lineage.get("reviewed_by") or not lineage.get("training_log"):
            raise Blocked("Thiếu reviewer/log xác nhận fit train, threshold validation và training feature version")
        log = Path(lineage["training_log"])
        if not log.is_file() or log.stat().st_size == 0:
            raise Blocked("Chưa có training log gốc tại đường dẫn được khai báo")
        training_version = lineage.get("training_feature_version")
        if type(training_version) is not int or training_version < 0:
            raise Blocked("Thiếu training_feature_version đã kiểm chứng")
        train_meta = dict(snapshots["gold.purchase_features"], version=training_version)
        dataset = read_snapshot(spark, train_meta).filter(
            (F.col("source_id") == SOURCE_ID) & (F.col("policy_version") == policy) & F.col("is_current"))
        counts = validate_training_splits(dataset, t)
        prevalence = counts["train"][1] / sum(counts["train"].values())
        baseline = f"constant_baseline_{policy}_{meta['training_snapshot']}"
        comparisons = []
        for split in ("validation", "test"):
            actual = evaluate_epp_model(model, dataset, split, threshold)
            scored = score_epp_model(model, dataset.filter((F.col("split") == split) & F.col("label").isNotNull()))
            confusion = sql_confusion(scored, threshold)
            for key in ("precision", "recall", "f1"):
                if actual[key] != confusion[key]:
                    raise ValueError("SQL confusion khác evaluator: " + key)
            for model_version, measured in ((version, actual), (baseline, evaluate_constant_baseline(counts, split, prevalence, threshold))):
                stored = frames["gold.ml_evaluation"].filter(
                    (F.col("model_version") == model_version) & (F.col("split") == split)).limit(2).collect()
                if len(stored) != 1:
                    raise ValueError("Evaluation thiếu/trùng model × split")
                compare_metrics(measured, stored[0].asDict())
                comparisons.append({"model_version": model_version, "split": split, "recomputed": measured,
                                    "stored": stored[0].asDict(), "confusion": confusion if model_version == version else None})
        return {"training_feature_version": training_version, "comparisons": comparisons}

    check("ML13_metrics_same_snapshot", metrics)

    def retry():
        path = lineage.get("retry_before_report") if lineage else None
        if not path or not Path(path).is_file():
            raise Blocked("Chưa có report trước retry; chạy audit trước/sau cùng batch inference")
        before = json.loads(Path(path).read_text())
        if before.get("model") != report["model"]:
            raise ValueError("Model registry đã thay đổi giữa hai lần")
        old = before["snapshots"]
        for table in TABLES:
            if table != "gold.purchase_predictions" and old[table] != snapshots[table]:
                raise ValueError("Input thay đổi giữa retry: " + table)
        prior = old["gold.purchase_predictions"]
        if prior["id"] != snapshots["gold.purchase_predictions"]["id"] or prior["version"] >= snapshots["gold.purchase_predictions"]["version"]:
            raise ValueError("Không có Delta commit prediction mới sau retry")
        old_predictions = read_snapshot(spark, prior).filter(F.col("model_version") == version)
        columns = [c for c in predictions_all.columns if c != "scored_at"]
        assert_same_rows(old_predictions, predictions_all, columns, "Retry thay đổi keys/scores/batch metadata")
        return {"before_version": prior["version"], "after_version": snapshots["gold.purchase_predictions"]["version"],
                "compared_columns": columns}

    check("T13_retry", retry)

    def stable():
        for table, old in snapshots.items():
            if old != table_snapshot(spark, table):
                raise ValueError("Writer đồng thời hoặc snapshot đã thay đổi: " + table)
        return "All pinned Delta snapshots unchanged during audit"
    check("snapshot_stable", stable)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", args.batch_id):
        parser.error("invalid batch-id")
    output = ROOT / "results/ml15_ml16" / args.batch_id
    output.mkdir(parents=True, exist_ok=True)
    report = {"scope": "read_only_cluster_audit_not_full_task_signoff", "batch_id": args.batch_id,
              "started_at": datetime.now(timezone.utc).isoformat(), "command": sys.argv, "checks": []}
    spark = None
    try:
        cfg = load_config(args.config)
        report["commit"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        # Explicit allowlist: never serialize arbitrary future secret config keys.
        report["config"] = {"mode": cfg["mode"], "ml": {k: cfg["ml"].get(k) for k in (
            "source_id", "policy_version", "observation_events", "random_seed")},
            "storage_root": cfg["storage"]["root"],
            "spark": {k: cfg["spark"].get(k) for k in (
                "master", "deploy_mode", "driver_memory", "executor_instances", "executor_cores",
                "executor_memory", "shuffle_partitions", "python")}}
        spark = get_spark(cfg, "clickflow-ml16-acceptance")
        report["runtime"] = {"spark": spark.version, "python": sys.version.split()[0],
                             "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
                             "master": spark.sparkContext.master, "application_id": spark.sparkContext.applicationId}
        lineage_file = output / "lineage.json"
        lineage = json.loads(lineage_file.read_text()) if lineage_file.exists() else {}
        report["lineage"] = lineage
        run_audit(spark, cfg, report, lineage)
    except Exception as exc:
        report["checks"].append({"name": "runner", "status": "FAIL", "error_type": type(exc).__name__, "reason": str(exc)[:1000]})
    finally:
        failed = any(c["status"] == "FAIL" for c in report["checks"])
        blocked = any(c["status"] == "BLOCKED" for c in report["checks"])
        report["status"] = "FAIL" if failed else "BLOCKED" if blocked else "PASS"
        report["exit_code"] = 1 if failed else 2 if blocked else 0
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        path = output / f"audit_{stamp}.json"
        path.write_text(json.dumps(report, indent=2, default=str) + "\n")
        print("ML16_REPORT " + str(path) + " " + report["status"], flush=True)
        if spark:
            spark.stop()
    return report["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())
