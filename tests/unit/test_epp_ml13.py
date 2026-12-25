"""Kiểm tra contract gold.ml_evaluation, constant baseline và luồng ML13."""
import json
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from machine_learning.jobs.train_model import run_ml13
from machine_learning.model import (
    EVALUATION_COLUMNS,
    EVALUATION_SCHEMA,
    build_evaluation_record,
    evaluate_constant_baseline,
)


class EPPML13Tests(unittest.TestCase):
    def test_evaluation_schema_matches_contract(self):
        contract = json.loads(Path("contracts/tables.json").read_text(encoding="utf-8"))
        cols = [c["name"] for c in contract["tables"]["gold.ml_evaluation"]["columns"]]
        self.assertEqual(list(EVALUATION_COLUMNS), cols)
        self.assertEqual([f.name for f in EVALUATION_SCHEMA.fields], cols)

    def test_constant_baseline_handles_zero_denominator_and_all_positive(self):
        counts = {"train": {0: 90, 1: 10}, "validation": {0: 80, 1: 20}, "test": {0: 75, 1: 25}}
        # train_prevalence = 0.10 < threshold 0.30 -> predicts all 0 -> precision/f1 None, recall 0.0
        below = evaluate_constant_baseline(counts, "test", train_prevalence=0.10, threshold=0.30)
        self.assertEqual(below["row_count"], 100)
        self.assertEqual(below["positive_count"], 25)
        self.assertAlmostEqual(below["pr_auc"], 0.25)
        self.assertAlmostEqual(below["roc_auc"], 0.5)
        self.assertIsNone(below["precision"])
        self.assertEqual(below["recall"], 0.0)
        self.assertIsNone(below["f1"])

        # train_prevalence = 0.10 >= threshold 0.05 -> predicts all 1 -> precision 0.25, recall 1.0
        above = evaluate_constant_baseline(counts, "test", train_prevalence=0.10, threshold=0.05)
        self.assertAlmostEqual(above["precision"], 0.25)
        self.assertAlmostEqual(above["recall"], 1.0)
        self.assertAlmostEqual(above["f1"], 0.4)

        rec = build_evaluation_record("constant_baseline_t05_b1", below, 0.0)
        self.assertEqual(rec["eligible_count"], 100)
        self.assertIsNone(rec["precision"])

    def test_run_ml13_writes_rf_and_baseline_evaluations(self):
        spark = MagicMock()
        spark.conf.get.return_value = "hdfs://cf-master:9000/lakehouse/warehouse"
        split_counts = {
            "train": {0: 90, 1: 10},
            "validation": {0: 40, 1: 10},
            "test": {0: 45, 1: 5},
        }
        val_metrics = {
            "split": "validation", "row_count": 50, "positive_count": 10,
            "threshold": 0.25, "precision": 0.5, "recall": 0.6, "f1": 0.545,
            "roc_auc": 0.81, "pr_auc": 0.62,
        }
        test_metrics = {
            "split": "test", "row_count": 50, "positive_count": 5,
            "threshold": 0.25, "precision": 0.4, "recall": 0.5, "f1": 0.444,
            "roc_auc": 0.79, "pr_auc": 0.55,
        }
        with patch("pyspark.sql.functions.col", return_value=MagicMock()), \
             patch("pyspark.sql.functions.coalesce", return_value=MagicMock()), \
             patch("pyspark.sql.functions.lit", return_value=MagicMock()), \
             patch("machine_learning.jobs.train_model.validate_training_splits", return_value=split_counts), \
             patch("machine_learning.jobs.train_model.train_epp_model", return_value=(MagicMock(), 12.5)), \
             patch("machine_learning.jobs.train_model.score_epp_model", return_value=MagicMock()), \
             patch("machine_learning.jobs.train_model.choose_threshold", return_value=(0.25, {"threshold": 0.25, "f1": 0.545})), \
             patch("machine_learning.jobs.train_model.evaluate_epp_model", side_effect=[val_metrics, test_metrics]), \
             patch("machine_learning.jobs.train_model.save_epp_model", return_value="hdfs://cf-master:9000/lakehouse/models/m1"), \
             patch("machine_learning.jobs.train_model.register_epp_model") as register, \
             patch("machine_learning.jobs.train_model.write_ml_evaluation") as write_eval:
            out = run_ml13(spark, "train_001")
            register.assert_called_once()
            write_eval.assert_called_once()
            records = write_eval.call_args.args[1]
            self.assertEqual(len(records), 4)
            keys = [(r["model_version"], r["split"]) for r in records]
            self.assertEqual(keys, [
                ("random_forest_epp_v4_cosmetics_t05_train_001", "validation"),
                ("random_forest_epp_v4_cosmetics_t05_train_001", "test"),
                ("constant_baseline_epp_v4_cosmetics_t05_train_001", "validation"),
                ("constant_baseline_epp_v4_cosmetics_t05_train_001", "test"),
            ])
            self.assertAlmostEqual(out["train_prevalence"], 0.1)


if __name__ == "__main__":
    unittest.main()
