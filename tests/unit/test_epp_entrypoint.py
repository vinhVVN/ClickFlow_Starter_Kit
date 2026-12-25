"""Kiểm tra submit wrapper truyền xác nhận snapshot qua môi trường."""
import unittest
from unittest.mock import MagicMock, patch

from machine_learning.jobs.build_purchase_features import main, run_ml11


class EPPEntrypointTests(unittest.TestCase):
    def test_snapshot_confirmation_required_before_spark(self):
        with patch('sys.argv', ['job', '--config', 'test.yaml', '--batch-id', 'b1']), \
             patch.dict('os.environ', {}, clear=True), \
             patch('common.spark_session.get_spark') as get_spark:
            with self.assertRaises(SystemExit) as error:
                main()
            self.assertEqual(error.exception.code, 2)
            get_spark.assert_not_called()

    def test_snapshot_environment_reaches_job(self):
        spark = MagicMock()
        with patch('sys.argv', ['job', '--config', 'test.yaml', '--batch-id', 'b1']), \
             patch.dict('os.environ', {'CLICKFLOW_EPP_STABLE_FULL_SNAPSHOT': '1'}, clear=True), \
             patch('common.config_loader.load_config', return_value={}), \
             patch('common.spark_session.get_spark', return_value=spark), \
             patch('machine_learning.jobs.build_purchase_features.run_ml11') as run:
            self.assertEqual(main(), 0)
            self.assertTrue(run.call_args.args[-1])
            spark.stop.assert_called_once()

    def test_run_ml11_only_builds_production_observation_t(self):
        spark = MagicMock()
        result = MagicMock()
        gold_features = MagicMock()
        gold_features.persist.return_value = gold_features
        gold_features.count.return_value = 42
        with patch('machine_learning.jobs.build_purchase_features.run_epp_features',
                   return_value=(result, {})) as run_features, \
             patch('machine_learning.jobs.build_purchase_features.prepare_purchase_features',
                   return_value=gold_features), \
             patch('machine_learning.jobs.build_purchase_features.merge_purchase_features') as merge:
            summary = run_ml11(spark, 'b1', observation_t=5, stable_full_snapshot=True)
            run_features.assert_called_once_with(spark, 'b1', observation_windows=(5,))
            merge.assert_called_once_with(gold_features, 'epp_v4_cosmetics_t05', 'gold.purchase_features')
            gold_features.unpersist.assert_called_once()
            self.assertEqual(summary['production_observation_t'], 5)
            self.assertEqual(summary['feature_count'], 42)


if __name__ == '__main__':
    unittest.main()
