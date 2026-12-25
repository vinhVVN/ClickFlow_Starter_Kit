"""Explicit Spark 3.5.7 local fixture tests, no Delta/HDFS/catalog required.
Run from repo root: python -m unittest discover -s tests/integration -p test_ml_local.py -v
"""
import copy
import csv
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import unittest

from common.identity import event_id, feature_id, session_key
from ingestion.source_io import digest_raw
from machine_learning.features import FEATURE_COLUMNS, build_prefix_features, build_dataset
from machine_learning.labels import attach_labels
from machine_learning.split_dataset import assign_temporal_split, dataset_counts

ROOT = Path(__file__).resolve().parents[2]


def utc_datetime(*args):
    return datetime(*args, tzinfo=timezone.utc)


class LocalMLTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        from pyspark.sql.types import StructType, StructField, _parse_datatype_string
        cls.spark = (SparkSession.builder.master('local[2]').appName('ClickFlow-ML04-06-fixture')
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.shuffle.partitions', '2')
            .config('spark.ui.enabled', 'false').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')
        if cls.spark.version != '3.5.7':
            raise RuntimeError('Expected pinned Spark 3.5.7')
        contract = json.loads((ROOT / 'contracts/tables.json').read_text())['tables']
        cls.schemas = {name: StructType([StructField(c['name'], _parse_datatype_string(c['type']), True)
            for c in contract[name]['columns']]) for name in
            ['silver.fact_events', 'silver.fact_sessions', 'silver.source_progress', 'gold.purchase_features']}
        path = ROOT / 'tests/fixtures/ml_events.csv'
        digest, _ = digest_raw(path)
        cls.raw = []
        with path.open() as f:
            for n, r in enumerate(csv.DictReader(f), 1):
                t = datetime.strptime(r['event_time'], '%Y-%m-%d %H:%M:%S UTC').replace(tzinfo=timezone.utc)
                cls.raw.append(dict(event_id=event_id('multi_category', digest, n),
                    source_id='multi_category', event_time=t, event_date=t.date(),
                    event_type=r['event_type'], product_id=int(r['product_id']),
                    product_key='multi_category:' + r['product_id'], category_id=int(r['category_id']),
                    category_code=r['category_code'], brand=r['brand'], price=Decimal(r['price']),
                    user_id=int(r['user_id']), user_session=r['user_session'],
                    user_key='multi_category:' + r['user_id'], session_missing=False, price_valid=True,
                    batch_id='fixture', ingested_at=t))
        cls.events = cls.frame('silver.fact_events', cls.raw)
        cls.features, cls.audit = build_prefix_features(cls.events, 'ml_fixture')
        cls.features = cls.features.cache()
        cls.rows = {r.session_key: r.asDict() for r in cls.features.collect()}
        cls.sessions = cls.make_sessions(cls.raw)
        cls.progress = cls.frame('silver.source_progress', [dict(source_id='multi_category',
            coverage_start=utc_datetime(2019, 10, 1), complete_through=utc_datetime(2019, 11, 1))])
        cls.dataset, _ = build_dataset(cls.events, cls.sessions, cls.progress, 'ml_fixture')
        cls.dataset = cls.dataset.cache()
        cls.data = {r.session_key: r.asDict() for r in cls.dataset.collect()}

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, 'spark'):
            cls.spark.stop()

    @classmethod
    def frame(cls, name, rows):
        return cls.spark.createDataFrame(rows, cls.schemas[name])

    @classmethod
    def make_sessions(cls, raw):
        grouped = {}
        for r in raw:
            if not r['session_missing'] and r['user_session']:
                key = session_key(r['source_id'], r['user_id'], r['user_session'])
                grouped.setdefault(key, []).append(r)
        rows = []
        for key, group in grouped.items():
            rows.append(dict(session_key=key, source_id=group[0]['source_id'],
                session_start=min(r['event_time'] for r in group),
                session_end=max(r['event_time'] for r in group),
                is_finalized=group[0]['user_session'] != 'm15',
                is_censored=group[0]['user_session'] == 'm15'))
        return cls.frame('silver.fact_sessions', rows)

    def key(self, n=10, source='multi_category'):
        return session_key(source, n, 'm' + str(n))

    def test_fixture_values_schema_and_oracle(self):
        expected = json.loads((ROOT / 'tests/expected/ml.json').read_text())
        statuses = {r.session_key: r.status for r in self.audit.collect()}
        for n in range(10, 16):
            item = expected['m' + str(n)]
            self.assertEqual(statuses[self.key(n)], item['status'])
            if item['status'] == 'eligible':
                for name in ('view_count', 'cart_count', 'elapsed_seconds', 'label'):
                    self.assertEqual(self.data[self.key(n)][name], item[name])
        row = self.rows[self.key()]
        self.assertEqual([row[c] for c in FEATURE_COLUMNS], [2, 1, 0, 1, 1, 120, 100., 100., 1, 10])
        self.assertEqual(row['feature_id'], feature_id(self.key(), '2019-10-03T10:02:00Z'))
        self.assertEqual(self.features.schema.simpleString(), self.schemas['gold.purchase_features'].simpleString())
        self.assertEqual(self.dataset.schema.simpleString(), self.schemas['gold.purchase_features'].simpleString())
        self.assertEqual(len(self.data), 3)
        self.assertEqual(self.data[self.key(10)]['split'], 'train')
        self.assertIsNone(self.data[self.key(15)]['split'])

    def test_future_mutation_removal_and_prefix_invariance(self):
        raw = copy.deepcopy(self.raw)
        for r in raw:
            if r['user_session'] == 'm10' and r['event_type'] == 'purchase':
                r.update(event_type='view', price=Decimal('99999'), category_code='future', product_key='multi_category:999')
        changed, _ = build_dataset(self.frame('silver.fact_events', raw), self.make_sessions(raw), self.progress, 'ml_fixture')
        changed_row = {r.session_key: r.asDict() for r in changed.collect()}[self.key()]
        self.assertEqual(changed_row['label'], 0)
        self.assertEqual({c: changed_row[c] for c in FEATURE_COLUMNS}, {c: self.data[self.key()][c] for c in FEATURE_COLUMNS})
        removed = [r for r in raw if not (r['user_session'] == 'm10' and r['event_time'].minute == 4)]
        new, _ = build_dataset(self.frame('silver.fact_events', removed), self.make_sessions(removed), self.progress, 'ml_fixture')
        result = {r.session_key: r.asDict() for r in new.collect()}[self.key()]
        self.assertEqual(result['label'], 0)
        self.assertEqual(result['feature_id'], self.data[self.key()]['feature_id'])
        self.assertEqual([result[c] for c in FEATURE_COLUMNS], [self.data[self.key()][c] for c in FEATURE_COLUMNS])

    def test_coverage_fail_closed_even_with_purchase(self):
        for progress in [[], [dict(source_id='multi_category', coverage_start=utc_datetime(2019, 10, 3, 10), complete_through=utc_datetime(2019, 10, 3, 10, 5))]]:
            result = attach_labels(self.features, self.events, self.sessions, self.frame('silver.source_progress', progress))
            self.assertTrue(all(r.label is None and r.is_censored for r in result.collect()))
        no_sessions = attach_labels(self.features, self.events, self.frame('silver.fact_sessions', []), self.progress)
        self.assertTrue(all(r.label is None for r in no_sessions.collect()))

    def test_null_prices_missing_sessions_source_isolation_and_retry(self):
        raw = copy.deepcopy(self.raw[:3])
        for r in raw:
            r.update(price=None, price_valid=False, category_code=None)
        cosmetics = copy.deepcopy(raw)
        for r in cosmetics:
            r.update(source_id='cosmetics', product_key='cosmetics:101', event_id='cosmetics_' + r['event_id'])
        missing = copy.deepcopy(raw)
        for r in missing:
            r.update(user_session=None, session_missing=True, event_id='missing_' + r['event_id'])
        frame = self.frame('silver.fact_events', raw + cosmetics + missing)
        first, _ = build_prefix_features(frame, 'retry')
        again, _ = build_prefix_features(frame.repartition(2), 'retry')
        a = {r.feature_id: r.asDict() for r in first.collect()}
        self.assertEqual(a, {r.feature_id: r.asDict() for r in again.collect()})
        self.assertEqual(len(a), 2)
        for r in a.values():
            self.assertIsNone(r['avg_viewed_price'])
            self.assertIsNone(r['max_viewed_price'])
            self.assertEqual(r['unique_categories'], 1)
        self.assertEqual(len({r['session_key'] for r in a.values()}), 2)

    def test_late_prefix_change_and_purchase_at_cutoff(self):
        raw = copy.deepcopy(self.raw[:4])
        late = dict(raw[0], event_id='late_fixture_identity', event_time=utc_datetime(2019, 10, 3, 10, 0, 30))
        changed, _ = build_prefix_features(self.frame('silver.fact_events', raw + [late]), 'late')
        new = changed.first()
        self.assertNotEqual(new.feature_id, self.rows[self.key()]['feature_id'])
        self.assertEqual(new.cart_count, 0)
        raw[2]['event_type'] = 'purchase'
        features, audit = build_prefix_features(self.frame('silver.fact_events', raw), 'cutoff')
        self.assertEqual(features.count(), 0)
        self.assertEqual(audit.first().status, 'already_purchased')

    def test_varied_prefix_values_internal_tie_and_view_price_only(self):
        raw = copy.deepcopy(self.raw[:3])
        raw[0].update(price=Decimal('10'), category_code='a')
        raw[1].update(price=Decimal('30'), category_code='b', product_key='multi_category:102')
        raw[2].update(event_type='remove_from_cart', price=Decimal('999'), category_code='b')
        # Tie entirely within the three-event prefix does not alter aggregates.
        raw[1]['event_time'] = raw[0]['event_time']
        features, audit = build_prefix_features(self.frame('silver.fact_events', raw), 'values')
        row = features.first()
        self.assertEqual(audit.first().status, 'eligible')
        self.assertEqual([row[c] for c in FEATURE_COLUMNS], [2, 0, 1, 2, 2, 120, 20., 30., 0, 10])

    def test_temporal_boundaries_closure_classes_and_disjoint_sessions(self):
        base = self.data[self.key()]
        cases = [
            ('train', utc_datetime(2019, 10, 20, 23, 27), 'train'),
            ('val', utc_datetime(2019, 10, 21, 0, 0), 'validation'),
            ('test', utc_datetime(2019, 10, 27, 0, 0), 'test'),
            ('closure_equal', utc_datetime(2019, 10, 20, 23, 28), None),
            ('cross', utc_datetime(2019, 10, 26, 23, 59), None),
            ('before', utc_datetime(2019, 9, 30, 23, 0), None),
            ('end', utc_datetime(2019, 10, 31, 23, 28), None),
        ]
        rows = []
        for i, (name, start, _) in enumerate(cases):
            rows.append(dict(base, feature_id=name, session_key=name, session_start=start,
                observation_time=start+timedelta(minutes=2), session_end=start+timedelta(minutes=2), label=i % 2))
        rows += [dict(rows[0], feature_id='cosmetics', session_key='cosmetics', source_id='cosmetics'),
                 dict(rows[0], feature_id='old', session_key='old', is_current=False),
                 dict(rows[0], feature_id='null', session_key='null', label=None),
                 dict(rows[0], feature_id='open', session_key='open', is_finalized=False)]
        out = assign_temporal_split(self.frame('gold.purchase_features', rows)).cache()
        result = {r.feature_id: r.split for r in out.collect()}
        for name, _, expected in cases:
            self.assertEqual(result[name], expected, name)
        for name in ('cosmetics', 'old', 'null', 'open'):
            self.assertIsNone(result[name])
        groups = {name: {k for k, v in result.items() if v == name} for name in ('train', 'validation', 'test')}
        self.assertFalse(groups['train'] & groups['validation'] | groups['train'] & groups['test'] | groups['validation'] & groups['test'])
        self.assertEqual(sum(r.row_count for r in dataset_counts(out).collect()), len(rows))
        print('SYNTHETIC_SPLIT_COUNTS', [r.asDict() for r in dataset_counts(out).collect()])
        out.unpersist()


if __name__ == '__main__':
    unittest.main(verbosity=2)
