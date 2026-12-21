"""Fast contract tests; these are not Spark integration tests."""
import ast
import json
from pathlib import Path
import unittest
from common.silver_clean import FACT_FIELDS, EVENT_TYPES
ROOT=Path(__file__).resolve().parents[1]

class ContractTest(unittest.TestCase):
    def test_schema(self):
        table=json.loads((ROOT/"contracts/tables.json").read_text())["tables"]["silver.fact_events"]
        self.assertEqual(FACT_FIELDS,[(x["name"],x["type"].lower()) for x in table["columns"]])
    def test_event_types(self):
        self.assertEqual(set(EVENT_TYPES),{"view","cart","purchase","remove_from_cart"})
    def test_job_sources_compile(self):
        files=["common/silver_clean.py","scripts/verify_etl07.py","scripts/pilot_etl07.py","scripts/preview_etl07_batch.py"]
        for name in files:
            ast.parse((ROOT/name).read_text(encoding="utf-8"),filename=name)
if __name__=="__main__":
    unittest.main()
