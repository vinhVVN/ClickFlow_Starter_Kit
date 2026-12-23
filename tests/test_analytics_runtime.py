import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, patch

from common.config_loader import load_config
from pipelines.sessions.analytics_runtime import guard, validate_config


class AnalyticsRuntimeTest(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1] / "configs"
        self.cluster = load_config(root / "cluster.yaml")
        self.local = load_config(root / "local.yaml")
        self.spark = Mock()
        self.spark.conf.get.return_value = "UTC"
        self.spark.sparkContext.master = "yarn"
        self.spark.sparkContext.getConf.return_value.get.return_value = "client"
        self.tables = ("silver.fact_sessions",)
        self.detail = self.spark.sql.return_value.first.return_value
        self.detail.format = "delta"
        self.detail.location = self.cluster["storage"]["root"] + "/tables/silver/fact_sessions"

    @patch("pipelines.sessions.analytics_runtime.qualified", side_effect=lambda _, path: path)
    def test_yarn_checks_delta_location_and_format(self, _):
        guard(self.spark, "batch_1", self.cluster, self.tables)
        self.detail.format = "parquet"
        with self.assertRaisesRegex(ValueError, "Delta"):
            guard(self.spark, "batch_1", self.cluster, self.tables)
        self.detail.format = "delta"
        self.detail.location += "_other"
        with self.assertRaisesRegex(ValueError, "Delta"):
            guard(self.spark, "batch_1", self.cluster, self.tables)

    def test_master_and_config_must_agree(self):
        for config in (None, self.local):
            with self.assertRaises(ValueError):
                guard(self.spark, "batch", config, ())
        self.spark.sparkContext.master = "local[2]"
        guard(self.spark, "batch", self.local, ())
        guard(self.spark, "batch", None, ())
        with self.assertRaises(ValueError):
            guard(self.spark, "batch", self.cluster, ())

    def test_reject_invalid_runtime(self):
        for batch in ("", "x' OR 1=1", "b"*121):
            with self.assertRaisesRegex(ValueError, "batch"):
                guard(self.spark, batch, self.cluster, ())
        self.spark.sparkContext.getConf.return_value.get.return_value = "cluster"
        with self.assertRaisesRegex(ValueError, "client"):
            guard(self.spark, "batch", self.cluster, ())
        self.spark.conf.get.return_value = "Asia/Ho_Chi_Minh"
        with self.assertRaisesRegex(ValueError, "UTC"):
            guard(self.spark, "batch", self.cluster, ())

    def test_invalid_contract(self):
        for section, key, bad in (
            ("analytics", "strict_order", False), ("analytics", "session_timeout_minutes", 20),
            ("project", "timezone", "GMT+7"), ("spark", "deploy_mode", "cluster"),
            ("storage", "root", "file:///tmp"), ("spark", "master", "local[2]"),
        ):
            config = deepcopy(self.cluster)
            config[section][key] = bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_config(config)
