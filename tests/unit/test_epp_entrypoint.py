"""Kiểm tra submit wrapper truyền xác nhận snapshot qua môi trường."""
from contextlib import ExitStack, nullcontext
import unittest

from pyspark import StorageLevel
from machine_learning.ml11_snapshot import _cache, ml11_snapshot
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

    def _start_job(self, rows=42, expected=42):
        stack = ExitStack()
        self.addCleanup(stack.close)
        path = 'machine_learning.jobs.build_purchase_features.'
        self.silver = (MagicMock(), MagicMock(), MagicMock())
        stack.enter_context(patch(path + 'load_silver', return_value=self.silver))
        self.features = MagicMock()
        self.snapshot = stack.enter_context(patch(
            path + 'ml11_snapshot',
            return_value=nullcontext((self.features, {'feature_count': expected}))))
        self.gold = MagicMock()
        self.gold.persist.return_value = self.gold
        self.gold.count.return_value = rows
        self.prepare = stack.enter_context(patch(path + 'prepare_purchase_features', return_value=self.gold))
        self.merge = stack.enter_context(patch(path + 'merge_purchase_features'))

    def test_run_ml11_only_builds_production_observation_t(self):
        self._start_job()
        summary = run_ml11(MagicMock(), 'b1', observation_t=5, stable_full_snapshot=True)
        self.snapshot.assert_called_once_with(*self.silver, 5)
        self.prepare.assert_called_once_with(self.features, 'epp_v4_cosmetics_t05', 'b1', observation_t=5)
        self.merge.assert_called_once_with(self.gold, 'epp_v4_cosmetics_t05', 'gold.purchase_features')
        self.gold.persist.assert_called_once_with(StorageLevel.DISK_ONLY)
        self.gold.unpersist.assert_called_once_with(blocking=True)
        self.assertEqual(summary['production_observation_t'], 5)
        self.assertEqual(summary['feature_count'], 42)

    def test_empty_or_partial_gold_never_published(self):
        for rows in (0, 41):
            with self.subTest(rows=rows):
                self._start_job(rows=rows)
                with self.assertRaises(RuntimeError):
                    run_ml11(MagicMock(), 'b1', stable_full_snapshot=True)
                self.merge.assert_not_called()
                self.gold.unpersist.assert_called_once_with(blocking=True)

    def test_merge_error_propagates_and_cache_released(self):
        self._start_job()
        self.merge.side_effect = RuntimeError("merge failed")
        with self.assertRaisesRegex(RuntimeError, "merge failed"):
            run_ml11(MagicMock(), 'b1', stable_full_snapshot=True)
        self.gold.unpersist.assert_called_once_with(blocking=True)

    def test_snapshot_releases_inputs_before_yield_and_blocks_missing_labels(self):
        for n in (2, 1):
            with self.subTest(rows=n), ExitStack() as stack:
                source = "machine_learning.ml11_snapshot."
                split, f14, labeled = [MagicMock(is_cached=False) for _ in range(3)]
                split.count.return_value = 7
                f14.count.return_value = 2
                labeled.count.return_value = n
                stack.enter_context(patch(source + 'assign_session_split', return_value=split))
                stack.enter_context(patch(source + '_prepare_prefix', return_value=(
                    MagicMock(), MagicMock(), MagicMock(), MagicMock(), {"audit_by_status": {"eligible": 2}})))
                stack.enter_context(patch(source + 'build_features', return_value=f14))
                stack.enter_context(patch(source + 'validate_label_inputs'))
                stack.enter_context(patch(source + 'labels_from_outcomes', return_value=labeled))
                expected = nullcontext() if n == 2 else self.assertRaisesRegex(RuntimeError, 'eligible')
                with expected, ml11_snapshot(MagicMock(), MagicMock(), MagicMock(), 5) as (df, stats):
                    self.assertIs(df, labeled)
                    self.assertEqual(stats['feature_count'], 2)
                    labeled.unpersist.assert_not_called()
                    f14.unpersist.assert_called_once_with(blocking=True)
                    split.unpersist.assert_called_once_with(blocking=True)
                labeled.unpersist.assert_called_once_with(blocking=True)

    def test_cache_only_releases_its_own_frames_on_failure(self):
        owned, external = MagicMock(is_cached=False), MagicMock(is_cached=True)
        with self.assertRaisesRegex(ValueError, "fixture"):
            with ExitStack() as stack:
                self.assertIs(_cache(stack, owned), owned)
                self.assertIs(_cache(stack, external), external)
                raise ValueError("fixture")
        owned.persist.assert_called_once_with(StorageLevel.DISK_ONLY)
        owned.unpersist.assert_called_once_with(blocking=True)
        external.persist.assert_not_called()
        external.unpersist.assert_not_called()


if __name__ == '__main__':
    unittest.main()
