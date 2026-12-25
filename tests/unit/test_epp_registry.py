"""Kiểm thử thuần Python cho metadata ML12 EPP registry."""

import unittest

from machine_learning.registry import (
    build_epp_registry_record,
    epp_feature_schema_hash,
    make_epp_model_version,
)


class EPPRegistryTests(unittest.TestCase):
    def test_hash_changes_with_t_and_record_is_epp_specific(self):
        self.assertNotEqual(epp_feature_schema_hash(5), epp_feature_schema_hash(6))
        record = build_epp_registry_record(
            "random_forest_epp_v4_cosmetics_t05_batch1",
            "hdfs:///clickflow/models/random_forest_epp_v4_cosmetics_t05_batch1",
            "epp_v4_cosmetics_t05", 5, 0.42, "batch1",
        )
        self.assertEqual(record["source_id"], "cosmetics")
        self.assertEqual(record["model_type"], "random_forest")
        self.assertEqual(record["status"], "CANDIDATE")

    def test_model_version_is_retry_stable(self):
        value = make_epp_model_version("epp_v4_cosmetics_t05", "batch1")
        self.assertEqual(value, "random_forest_epp_v4_cosmetics_t05_batch1")
        self.assertEqual(value, make_epp_model_version("epp_v4_cosmetics_t05", "batch1"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
