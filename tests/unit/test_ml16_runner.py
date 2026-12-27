"""Fail-closed evidence behavior before a Spark session can be created."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from machine_learning.jobs import verify_ml16


class ML16RunnerTests(unittest.TestCase):
    def test_startup_failure_writes_nonzero_report_without_config_secrets(self):
        config = {'mode': 'cluster', 'ml': {'source_id': 'cosmetics', 'observation_events': 5,
                  'policy_version': 'epp_v4_cosmetics_t05', 'random_seed': 42, 'password': 'NEVER_EXPORT'},
                  'storage': {'root': 'hdfs://fixture.invalid/lakehouse'},
                  'spark': {'master': 'yarn', 'secret': 'NEVER_EXPORT'}}
        with tempfile.TemporaryDirectory() as temp, \
             patch.object(verify_ml16, 'ROOT', Path(temp)), \
             patch.object(verify_ml16.sys, 'argv', ['verify_ml16.py', '--config', 'fixture.yaml', '--batch-id', 'fixture']), \
             patch.object(verify_ml16, 'load_config', return_value=config), \
             patch.object(verify_ml16.subprocess, 'check_output', return_value='fixture_commit\n'), \
             patch.object(verify_ml16, 'get_spark', side_effect=RuntimeError('fixture startup failure')):
            self.assertEqual(verify_ml16.main(), 1)
            reports = list(Path(temp).rglob('audit_*.json'))
            self.assertEqual(len(reports), 1)
            text = reports[0].read_text()
            self.assertNotIn('NEVER_EXPORT', text)
            report = json.loads(text)
            self.assertEqual(report['status'], 'FAIL')
            self.assertEqual(report['exit_code'], 1)
            self.assertEqual(report['checks'][0]['error_type'], 'RuntimeError')


if __name__ == '__main__':
    unittest.main()
