"""Offline safety/semantic checks for the Superset deployment specification."""
import json
from pathlib import Path
import tempfile
import unittest

from dashboard.build_ml15 import specification, dashboard_layout, native_filters, apply_spec


class ML15SpecTests(unittest.TestCase):
    def test_chart_data_and_filter_scope(self):
        spec = specification()
        charts = {c['key']: c for c in spec['charts']}
        ids = {key: n + 1 for n, key in enumerate(charts)}
        datasets = {key: n + 1 for n, key in enumerate(spec['datasets'])}
        for chart in charts.values():
            self.assertIn(chart['dataset'], datasets)
            self.assertEqual(chart['params']['time_range'], 'No filter')
        expression = charts['rate']['params']['metric']['sqlExpression']
        self.assertIn('SUM(predicted_buyers)', expression)
        self.assertIn('NULLIF(SUM(scored_sessions),0)', expression)
        self.assertNotIn('AVG', expression)
        filters = native_filters(spec, datasets, ids)
        date, split = filters
        self.assertEqual(set(date['chartsInScope']), {ids[k] for k in spec['filter_scopes']['observation_date']})
        self.assertEqual(set(split['chartsInScope']), {ids['evaluation'], ids['audit']})
        for filt in filters:
            self.assertFalse(set(filt['chartsInScope']) & set(filt['scope']['excluded']))
            self.assertEqual(set(filt['chartsInScope']) | set(filt['scope']['excluded']), set(ids.values()))
        layout = dashboard_layout(spec, ids)
        self.assertEqual({v['meta']['chartId'] for v in layout.values() if isinstance(v, dict) and v.get('type') == 'CHART'}, set(ids.values()))
        self.assertNotIn('password', json.dumps(spec).lower())
        self.assertNotIn('session_key', charts['evaluation']['params']['all_columns'])

    def test_existing_unmanaged_dashboard_is_never_overwritten(self):
        class API:
            url = 'http://fixture.invalid'
            def request(self, method, path, body=None):
                if method != 'GET':
                    raise AssertionError('Unexpected mutation')
                return {'count': 1}
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(ValueError, 'không ghi đè'):
                apply_spec(API(), specification(), 1, Path(temp)/'state.json')

    def test_state_from_other_endpoint_is_rejected_before_network(self):
        class API:
            url = 'http://fixture.invalid'
            def request(self, *args):
                raise AssertionError('Unexpected network call')
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/'state.json'
            path.write_text(json.dumps({'url': 'http://other.invalid', 'database_id': 1}))
            with self.assertRaises(ValueError):
                apply_spec(API(), specification(), 1, path)


if __name__ == '__main__':
    unittest.main()
