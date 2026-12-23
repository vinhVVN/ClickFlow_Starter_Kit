"""Kiểm tra chặn train khi dữ liệu đánh giá chưa sẵn sàng."""
import unittest
from unittest.mock import patch

from pyspark.sql import SparkSession

from machine_learning.config import FEATURE_COLUMNS
from machine_learning.jobs.train_model import run_ml13
from machine_learning.model import validate_training_splits


class TrainingReadinessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("epp-train-readiness")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def data(self, pairs):
        schema = ("source_id string, split string, observation_interaction_count int, "
                  "label int, policy_version string, is_current boolean, "
                  + ", ".join(f"{name} double" for name in FEATURE_COLUMNS))
        rows = [("cosmetics", split, 5, label, "epp_v4_cosmetics_t05", True,
                 *([1.0] * len(FEATURE_COLUMNS))) for split, label in pairs]
        return self.spark.createDataFrame(rows, schema)

    def test_complete_splits_and_missing_classes(self):
        pairs = [(s, label) for s in ("train", "validation", "test") for label in (0, 1)]
        self.assertEqual(validate_training_splits(self.data(pairs), 5)["validation"], {0: 1, 1: 1})
        for removed in ("validation", "test"):
            incomplete = [(s, label) for s, label in pairs if s != removed or label != 1]
            with self.subTest(split=removed), self.assertRaisesRegex(ValueError, removed):
                validate_training_splits(self.data(incomplete), 5)

    def test_missing_validation_does_not_fit_or_save(self):
        frame = self.data([("train", 0), ("train", 1), ("test", 0), ("test", 1)])
        class Catalog:
            def table(self, name):
                return frame
        with patch("machine_learning.jobs.train_model.train_epp_model") as train, \
             patch("machine_learning.jobs.train_model.save_epp_model") as save, \
             patch("machine_learning.jobs.train_model.register_epp_model") as register:
            with self.assertRaisesRegex(ValueError, "validation"):
                run_ml13(Catalog(), "fixture")
            train.assert_not_called()
            save.assert_not_called()
            register.assert_not_called()


if __name__ == "__main__":
    unittest.main()
