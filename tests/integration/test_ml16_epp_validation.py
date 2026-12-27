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
from machine_learning.acceptance import compare_metrics, sql_confusion, assert_same_rows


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

    def test_null_nan_and_bad_metadata_are_rejected(self):
        gold = prepare_purchase_features(self._features(), "epp_v4_cosmetics_t05", "b1", 5)
        for column, value, dtype in (("source_id", None, "string"),
                                      ("observation_interaction_count", None, "int"),
                                      ("split", None, "string"), ("label", 2, "int"),
                                      ("feature_id", " ", "string"),
                                      (FEATURE_COLUMNS[0], float("nan"), "double")):
            with self.subTest(feature=column), self.assertRaises(ValueError):
                validate_features(gold.withColumn(column, F.lit(value).cast(dtype)), 5)
        base = (gold.select("feature_id", "session_key", "source_id", "observation_time")
                .withColumn("model_version", F.lit("rf"))
                .withColumn("probability", F.lit(.5))
                .withColumn("prediction", F.lit(1))
                .withColumn("scored_at", F.expr("current_timestamp() + INTERVAL 1 DAY")))
        self.assertEqual(validate_predictions(base, gold, "rf", threshold=.5,
                         require_complete=True, require_fresh=True)["prediction_count"], 1)
        cases = (("model_version", None, "string"), ("probability", float("nan"), "double"),
                 ("probability", float("inf"), "double"), ("prediction", None, "int"),
                 ("prediction", 0, "int"), ("session_key", "wrong", "string"),
                 ("source_id", "multi_category", "string"), ("feature_id", None, "string"))
        for column, value, dtype in cases:
            with self.subTest(prediction=column, value=value), self.assertRaises(ValueError):
                validate_predictions(base.withColumn(column, F.lit(value).cast(dtype)), gold, "rf", threshold=.5)
        with self.assertRaisesRegex(ValueError, "thiếu prediction"):
            validate_predictions(base.limit(0), gold, "rf", require_complete=True)
        with self.assertRaisesRegex(ValueError, "stale"):
            validate_predictions(base.withColumn("scored_at", F.to_timestamp(F.lit("2000-01-01"))),
                                 gold, "rf", require_fresh=True)

    def test_sql_confusion_null_metrics_and_multiset_comparison(self):
        scored = self.spark.createDataFrame([(1, .8), (0, .7), (0, .1), (1, .2), (None, .9)],
                                           "label int, probability_positive double")
        metrics = sql_confusion(scored, .5)
        self.assertEqual([metrics[k] for k in ("tp", "fp", "tn", "fn")], [1, 1, 1, 1])
        self.assertEqual(metrics["eligible_count"], 4)
        self.assertEqual(metrics["f1"], .5)
        undefined = sql_confusion(scored, 1.0)
        self.assertIsNone(undefined["precision"])
        self.assertIsNone(undefined["f1"])
        actual = dict(row_count=4, positive_count=2, threshold=.5, precision=None,
                      recall=0., f1=None, pr_auc=.5, roc_auc=.5)
        expected = dict(actual, eligible_count=4)
        compare_metrics(actual, expected)
        with self.assertRaises(ValueError):
            compare_metrics(actual, dict(expected, precision=0.))
        with self.assertRaises(ValueError):
            compare_metrics(actual, dict(expected, roc_auc=float("nan")))
        a = self.spark.createDataFrame([(1,), (2,)], "key int")
        b = self.spark.createDataFrame([(1,), (1,)], "key int")
        with self.assertRaises(ValueError):
            assert_same_rows(a, b, ["key"], "changed")


if __name__ == "__main__":
    unittest.main(verbosity=2)
