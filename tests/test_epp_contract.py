"""Kiểm tra contract EPP và DDL đồng bộ, không cần Spark/Delta."""
import json
import re
import unittest
from pathlib import Path

from machine_learning.config import FEATURE_COLUMNS

ROOT = Path(__file__).resolve().parents[1]


class EPPContractTests(unittest.TestCase):
    def test_purchase_feature_ddl_and_prediction_view(self):
        spec = json.loads((ROOT / 'contracts/tables.json').read_text())['tables']['gold.purchase_features']
        sql = (ROOT / 'contracts/create_tables.sql').read_text()
        match = re.search(r'CREATE TABLE IF NOT EXISTS gold\.purchase_features\s*\((.*?)\)\s*USING DELTA', sql, re.S)
        self.assertIsNotNone(match)
        ddl = [tuple(part.strip().split()) for part in match.group(1).split(',')]
        self.assertEqual(ddl, [(c['name'], c['type']) for c in spec['columns']])
        types = dict(ddl)
        self.assertEqual(len(FEATURE_COLUMNS), 14)
        self.assertTrue(all(types.get(name) == 'DOUBLE' for name in FEATURE_COLUMNS))
        self.assertEqual(types['feature_updated_at'], 'TIMESTAMP')
        view = sql.split('CREATE VIEW IF NOT EXISTS gold.v_purchase_predictions AS', 1)[1].split(';', 1)[0]
        self.assertIn('f.is_current=true', view)
        self.assertIn('p.scored_at > f.feature_updated_at', view)
        self.assertIn("m.status='ACTIVE'", view)


if __name__ == '__main__':
    unittest.main()
