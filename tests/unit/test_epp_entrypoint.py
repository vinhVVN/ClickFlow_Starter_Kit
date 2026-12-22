"""Kiểm tra submit wrapper truyền xác nhận snapshot qua môi trường."""
import unittest
from unittest.mock import MagicMock, patch

from machine_learning.jobs.build_purchase_features import main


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


if __name__ == '__main__':
    unittest.main()
