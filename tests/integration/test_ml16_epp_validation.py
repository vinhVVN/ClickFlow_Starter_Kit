"""ML16: kiểm thử integrity/leakage cho EPP production T=5."""

from datetime import datetime, timezone
import json
from pathlib import Path
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from machine_learning.config import FEATURE_COLUMNS
from common.identity import feature_id
from machine_learning.gold_writer import prepare_purchase_features
from machine_learning.validation import (
    validate_features, validate_no_purchase_leakage, validate_predictions,
)


class ML16EPPValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("ml16-epp-validation")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _features(self):
        now = datetime(2019, 10, 10, 10, 0, tzinfo=timezone.utc)
        values = ("s1", "cosmetics", now, now, now, 5, "train", 1, None)
        row = values + tuple(float(i + 1) for i in range(len(FEATURE_COLUMNS)))
        columns = ("session_key", "source_id", "session_start", "session_end",
                   "observation_time", "observation_interaction_count", "split", "label",
                   "label_exclusion_reason",
                   *FEATURE_COLUMNS)
        return self.spark.createDataFrame([row], ", ".join([
            "session_key string", "source_id string", "session_start timestamp",
            "session_end timestamp", "observation_time timestamp",
            "observation_interaction_count int", "split string", "label int",
            "label_exclusion_reason string",
            *[f"{c} double" for c in FEATURE_COLUMNS]
        ]))

    def test_feature_integrity_and_prediction_keys(self):
        gold = prepare_purchase_features(self._features(), "epp_v4_cosmetics_t05", "b1", 5)
        audit = validate_features(gold, 5)
        self.assertEqual(audit["row_count"], 1)
        predictions = gold.select("feature_id", "session_key").withColumn(
            "model_version", F.lit("rf_epp_v4_cosmetics_t05_b1"))
        predictions = predictions.withColumn("probability", F.lit(1.0)) \
            .withColumn("prediction", F.lit(1))
        self.assertEqual(validate_predictions(predictions, gold, "rf_epp_v4_cosmetics_t05_b1")["prediction_count"], 1)

    def test_purchase_at_cutoff_is_rejected_as_leakage(self):
        gold = prepare_purchase_features(self._features(), "epp_v4_cosmetics_t05", "b1", 5)
        events = self.spark.createDataFrame(
            [("p1", "purchase", datetime(2019, 10, 10, 10, 0, tzinfo=timezone.utc))],
            "event_id string, event_type string, event_time timestamp")
        links = self.spark.createDataFrame([("p1", "s1")], "event_id string, session_key string")
        with self.assertRaisesRegex(ValueError, "leakage"):
            validate_no_purchase_leakage(gold, events, links)

    def test_gold_schema_and_cutoff_identity(self):
        features = self._features()
        original = prepare_purchase_features(features, "epp_v4_cosmetics_t05", "b1", 5)
        changed = prepare_purchase_features(
            features.withColumn("observation_time", F.expr("observation_time + INTERVAL 1 SECOND")),
            "epp_v4_cosmetics_t05", "b1", 5)
        contract = json.loads((Path(__file__).resolve().parents[2] / "contracts/tables.json").read_text())
        expected = [(c["name"], c["type"].lower())
                    for c in contract["tables"]["gold.purchase_features"]["columns"]]
        self.assertEqual(original.dtypes, expected)
        self.assertEqual(original.first().feature_id,
                         feature_id("s1", "2019-10-10T10:00:00Z", "epp_v4_cosmetics_t05"))
        self.assertNotEqual(original.first().feature_id, changed.first().feature_id)
        self.assertIsNotNone(original.first().feature_updated_at)


if __name__ == "__main__":
    unittest.main(verbosity=2)
