"""ClickHouse 24.8 integration tests, schema 1.0.0 revision 3.
Run from project root with OLIST_RUN_CLICKHOUSE_TESTS=1.
Uses Docker Compose and an isolated, randomly named database. No production writes.
"""
import hashlib
import json
import os
import re
import subprocess
import unittest
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
TABLES = {'schema_metadata', 'raw_events', 'batch_runs', 'event_conflicts',
          'fact_orders', 'fact_order_items', 'fact_payments', 'fact_deliveries'}
VIEWS = set('v_event_identity_summary v_canonical_events v_conflicting_events v_batch_runs v_orders v_order_items v_payments v_deliveries v_order_financials v_order_lifecycle v_delivery_performance v_metrics_1m v_metrics_5m v_metrics_daily v_metrics_weekly v_category_revenue v_region_revenue v_seller_delivery_performance'.split())
CREATED = '2018-08-01 10:00:00.000000'
APPROVED = '2018-08-01 10:01:00.000000'
DISPATCHED = '2018-08-02 10:00:00.000000'
COMPLETED = '2018-08-05 10:00:00.000000'
ESTIMATE = '2018-08-06 00:00:00.000000'


@unittest.skipUnless(os.getenv('OLIST_RUN_CLICKHOUSE_TESTS') == '1',
                     'Set OLIST_RUN_CLICKHOUSE_TESTS=1 to run live integration tests')
class TestClickHouseIntegrity(unittest.TestCase):
    @classmethod
    def cli(cls, sql, multi=False, database=None, check=True):
        db = database or cls.db
        if not re.fullmatch(r'olist_ci_[0-9a-f]{32}|default', db):
            raise ValueError('Unsafe test database')
        shell = ('exec clickhouse-client --host 127.0.0.1 '
                 '--user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" '
                 '--database ' + db + ' --input_format_defaults_for_omitted_fields=1 --join_default_strictness=ALL' + (' --multiquery' if multi else ''))
        result = subprocess.run(['docker', 'compose', 'exec', '-T', 'clickhouse',
                                 'sh', '-c', shell], input=sql, text=True,
                                encoding='utf-8', capture_output=True, cwd=ROOT,
                                timeout=180)
        if check and result.returncode:
            raise AssertionError(f'ClickHouse exit {result.returncode}: {result.stderr}')
        return result

    @classmethod
    def setUpClass(cls):
        cls.db = 'olist_ci_' + uuid4().hex
        source = (ROOT / 'clickhouse' / 'init.sql').read_text(encoding='utf-8-sig')
        # Fail closed if the source no longer matches the audited database routing.
        source, n = re.subn(r'\bolist_analytics\b', cls.db, source)
        if n != 3 or not re.search(r'CREATE DATABASE IF NOT EXISTS ' + cls.db + r';', source) or not re.search(r'USE ' + cls.db + r';', source):
            raise AssertionError('Unexpected schema database routing; review test harness')
        cls.schema = source
        cls.cli('CREATE DATABASE ' + cls.db, database='default')
        cls.addClassCleanup(cls.cli, 'DROP DATABASE ' + cls.db + ' SYNC', database='default')
        cls.cli(cls.schema, multi=True)

    def setUp(self):
        self.cli('\n'.join('TRUNCATE TABLE ' + t + ';' for t in sorted(TABLES - {'schema_metadata'})), multi=True)
        self.batch = str(uuid4())
        self.created_id = str(uuid4())
        self.approved_id = str(uuid4())
        self.dispatch_id = str(uuid4())
        self.completed_id = str(uuid4())

    def rows(self, sql):
        out = self.cli(sql.rstrip(';') + ' FORMAT JSONEachRow').stdout
        return [json.loads(line, parse_float=Decimal) for line in out.splitlines() if line.strip()]

    def one(self, sql):
        rows = self.rows(sql)
        self.assertEqual(len(rows), 1, sql)
        return rows[0]

    def scalar(self, sql):
        row = self.one(sql)
        self.assertEqual(len(row), 1)
        return next(iter(row.values()))

    def count(self, table):
        return int(self.scalar('SELECT count() FROM ' + table))

    def insert(self, table, row, check=True):
        self.assertIn(table, TABLES)
        return self.cli('INSERT INTO ' + table + ' FORMAT JSONEachRow\n' + json.dumps(row, ensure_ascii=False) + '\n', check=check)

    def reject(self, table, row, constraint):
        result = self.insert(table, row, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Code: 469', result.stderr)
        self.assertIn(constraint, result.stderr)

    def raw(self, **changes):
        # Synthetic SQL fixtures: not a substitute for event_schema unit tests.
        payload = {'order_id': 'order_001', 'customer_id': 'customer_001'}
        row = dict(event_id=self.approved_id, event_type='order.approved',
                   event_time=APPROVED, producer_time='2026-12-20 12:00:00',
                   schema_version='1.0.0', order_id='order_001', customer_id='customer_001',
                   payload_json=json.dumps(payload), raw_event_json=json.dumps(payload),
                   business_content_hash=hashlib.sha256(json.dumps(payload).encode()).hexdigest(),
                   kafka_topic='order-events', kafka_partition=0, kafka_offset=0,
                   source_bucket='olist-raw-events', source_object_key='fixture.json', batch_id=self.batch)
        row.update(changes)
        return row

    def order(self, order_id='order_001', **changes):
        row = dict(order_id=order_id, customer_id='customer_001', customer_unique_id='unique_001',
                   customer_city='sao paulo', customer_state='SP', order_created_at=CREATED,
                   created_event_id=self.created_id, has_order_created=1, has_order_approved=0,
                   estimated_delivery_at=ESTIMATE, batch_id=self.batch, version=1)
        row.update(changes)
        return row

    def item(self, seq=1, **changes):
        row = dict(order_id='order_001', order_item_id=seq, product_id='product_001',
                   seller_id='seller_001', product_category_name='electronics', price='100.00',
                   freight_value='10.00', order_created_at=CREATED, source_event_id=self.created_id,
                   batch_id=self.batch, version=1)
        row.update(changes)
        return row

    def payment(self, seq=1, **changes):
        row = dict(order_id='order_001', payment_sequential=seq, payment_type='credit_card',
                   payment_installments=2, payment_value='150.00', payment_event_time=APPROVED,
                   timestamp_source='order_approved_at', timestamp_is_proxy=1,
                   source_event_id=str(uuid4()), batch_id=self.batch, version=1)
        row.update(changes)
        return row

    def delivery(self, **changes):
        row = dict(order_id='order_001', dispatched_at=DISPATCHED, completed_at=COMPLETED,
                   estimated_delivery_at=ESTIMATE, dispatched_event_id=self.dispatch_id,
                   completed_event_id=self.completed_id, batch_id=self.batch, version=1)
        row.update(changes)
        return row

    def financial_fixture(self):
        self.insert('fact_orders', self.order())
        self.insert('fact_order_items', self.item())
        self.insert('fact_order_items', self.item(2, price='200.00', freight_value='20.00', product_category_name='furniture'))
        self.insert('fact_payments', self.payment())
        self.insert('fact_payments', self.payment(2, payment_value='180.00'))

    def money(self, actual, expected):
        self.assertEqual(Decimal(str(actual)), Decimal(expected))

    # CI-01 / CI-02: inventory and contract
    def test_01_inventory(self):
        rows = self.rows('SELECT name, engine FROM system.tables WHERE database = currentDatabase()')
        self.assertEqual({r['name'] for r in rows if r['engine'] == 'View'}, VIEWS)
        self.assertEqual({r['name'] for r in rows if r['engine'] != 'View'}, TABLES)
        for r in rows:
            if r['name'] in TABLES:
                self.assertEqual(r['engine'], 'MergeTree' if r['name'] == 'raw_events' else 'ReplacingMergeTree')

    def test_02_column_types(self):
        for table, column, expected in [('raw_events','event_id','UUID'), ('raw_events','event_time',"DateTime64(6, 'UTC')"), ('fact_order_items','price','Decimal(18, 2)'), ('fact_payments','payment_value','Decimal(18, 2)')]:
            with self.subTest(table=table, column=column):
                self.assertEqual(self.scalar(f"SELECT type FROM system.columns WHERE database=currentDatabase() AND table='{table}' AND name='{column}'"), expected)

    def test_03_metadata(self):
        actual = {r['metadata_key']:r['metadata_value'] for r in self.rows('SELECT metadata_key, metadata_value FROM schema_metadata FINAL')}
        self.assertEqual(actual, dict(schema_version='1.0.0', database_role='historical_olap_store', event_schema_version='1.0.0', currency='BRL', monetary_representation='decimal', monetary_scale='2', timestamp_standard='UTC', aggregation_granularity_seconds='60'))

    def test_04_all_views(self):
        for view in sorted(VIEWS):
            with self.subTest(view=view):
                self.rows('SELECT * FROM ' + view + ' LIMIT 1')

    # CI-03 / CI-04 / CI-05
    def test_05_raw_constraints(self):
        for changes, constraint in [({'event_type':'unknown'},'raw_event_type_valid'), ({'schema_version':'9'},'raw_schema_version_valid'), ({'order_id':''},'raw_order_id_valid'), ({'customer_id':''},'raw_customer_id_valid'), ({'business_content_hash':'x'*64},'raw_hash_valid'), ({'payload_json':'{'},'raw_payload_json_valid'), ({'raw_event_json':'{'},'raw_event_json_valid'), ({'kafka_topic':'payment-events'},'raw_topic_routing_valid')]:
            with self.subTest(constraint=constraint):
                self.reject('raw_events', self.raw(**changes), constraint)
        self.assertEqual(self.count('raw_events'), 0)

    def test_06_duplicate_event(self):
        self.insert('raw_events', self.raw())
        self.insert('raw_events', self.raw(producer_time='2026-12-20 12:01:00', kafka_offset=1))
        self.assertEqual(self.count('raw_events'), 2)
        self.assertEqual(self.count('v_canonical_events'), 1)
        self.assertEqual(int(self.scalar('SELECT physical_row_count FROM v_canonical_events')), 2)
        self.assertEqual(self.count('v_conflicting_events'), 0)

    def test_07_conflicting_event(self):
        self.insert('raw_events', self.raw())
        self.insert('raw_events', self.raw(business_content_hash='a'*64, kafka_offset=1))
        self.assertEqual(self.count('v_canonical_events'), 0)
        self.assertEqual(int(self.scalar('SELECT content_variant_count FROM v_conflicting_events')), 2)

    def test_08_distinct_event_ids(self):
        self.insert('raw_events', self.raw())
        self.insert('raw_events', self.raw(event_id=str(uuid4()), kafka_offset=1))
        self.assertEqual(self.count('v_canonical_events'), 2)

    # CI-06 / CI-07
    def test_09_fact_replacement(self):
        self.insert('fact_orders', self.order(version=2, has_order_approved=1, order_approved_at=APPROVED, approved_event_id=self.approved_id))
        self.insert('fact_orders', self.order(version=1))
        self.assertEqual(self.count('v_orders'), 1)
        self.assertEqual(int(self.scalar('SELECT has_order_approved FROM v_orders')), 1)

    def test_10_money_constraints(self):
        for table, row, constraint in [('fact_order_items',self.item(price='-0.01'),'fact_item_price_valid'), ('fact_order_items',self.item(freight_value='-0.01'),'fact_item_freight_valid'), ('fact_order_items',self.item(price='1000000000000.00'),'fact_item_price_valid'), ('fact_payments',self.payment(payment_value='-0.01'),'fact_payment_value_valid'), ('fact_payments',self.payment(timestamp_is_proxy=0),'fact_payment_proxy_valid'), ('fact_payments',self.payment(seq=0),'fact_payment_sequence_valid')]:
            with self.subTest(constraint=constraint):
                self.reject(table,row,constraint)

    def test_11_exact_decimal(self):
        self.insert('fact_order_items', self.item(price='0.10'))
        self.insert('fact_order_items', self.item(2, price='0.20'))
        self.money(self.scalar('SELECT sum(price) FROM v_order_items'), '0.30')

    def test_12_max_money(self):
        self.insert('fact_order_items', self.item(price='999999999999.99'))
        self.money(self.scalar('SELECT price FROM v_order_items'), '999999999999.99')

    # CI-08 / CI-09 / CI-10
    def test_13_financials(self):
        self.financial_fixture()
        r = self.one('SELECT * FROM v_order_financials')
        for k,v in [('gmv','300.00'),('freight_value','30.00'),('order_value','330.00'),('payment_total','330.00')]:
            self.money(r[k],v)
        self.assertEqual(int(r['order_item_count']),2)
        self.assertEqual(int(r['payment_record_count']),2)
        self.assertEqual(int(r['has_payment_record']),1)

    def test_14_many_to_many(self):
        self.financial_fixture()
        self.money(self.scalar('SELECT sum(i.price) FROM v_order_items i INNER JOIN v_payments p ON i.order_id=p.order_id'),'600.00')
        self.money(self.scalar('SELECT gmv FROM v_order_financials'),'300.00')

    def test_15_missing_payment_and_delivery(self):
        self.insert('fact_orders', self.order())
        self.money(self.scalar('SELECT payment_total FROM v_order_financials'),'0.00')
        self.assertEqual(self.scalar('SELECT observed_lifecycle_state FROM v_order_lifecycle'),'order_created')
        self.assertEqual(self.count('v_delivery_performance'),0)

    def test_16_partial_order(self):
        self.insert('fact_orders',self.order(has_order_created=0,order_created_at=None,created_event_id=None,customer_unique_id=None,customer_city=None,customer_state=None))
        self.insert('fact_payments',self.payment())
        self.assertEqual(int(self.scalar('SELECT is_partial_order FROM v_order_lifecycle')),1)
        self.money(self.scalar('SELECT payment_total FROM v_order_financials'),'150.00')
        self.insert('fact_orders',self.order(version=2))
        self.assertEqual(int(self.scalar('SELECT is_partial_order FROM v_order_lifecycle')),0)

    # CI-11 / CI-12 / CI-13
    def test_17_minute_metrics(self):
        self.financial_fixture()
        rows = self.rows('SELECT * FROM v_metrics_1m ORDER BY window_start_epoch')
        self.assertEqual(len(rows),2)
        self.money(rows[0]['gmv'],'300.00')
        self.money(rows[1]['payment_total'],'330.00')
        self.assertEqual(int(rows[0]['order_created_count']),1)
        self.assertEqual(int(rows[1]['payment_record_count']),2)
        self.assertIsNone(rows[1]['aov'])

    def test_18_weighted_aov(self):
        self.financial_fixture()
        for n in range(2,5):
            oid=f'order_{n:03}'
            ts='2018-08-01 10:02:00'
            self.insert('fact_orders',self.order(oid,order_created_at=ts))
            self.insert('fact_order_items',self.item(order_id=oid,order_created_at=ts,price='100.00'))
        for view in ['v_metrics_5m','v_metrics_daily','v_metrics_weekly']:
            with self.subTest(view=view):
                r=self.one('SELECT * FROM '+view)
                self.assertEqual(int(r['order_created_count']),4)
                self.money(r['gmv'],'600.00')
                self.assertAlmostEqual(float(r['aov']),150.0)

    def test_19_window_boundaries(self):
        for n,ts in enumerate(['2018-08-05 23:59:59','2018-08-06 00:00:00','2018-08-06 00:05:00']):
            self.insert('fact_orders',self.order(f'boundary_{n}',order_created_at=ts))
        self.assertEqual(self.count('v_metrics_5m'),3)
        self.assertEqual(self.count('v_metrics_daily'),2)
        self.assertEqual(self.count('v_metrics_weekly'),2)

    # CI-14 / CI-15 / CI-16 / CI-17
    def test_20_category(self):
        self.financial_fixture()
        self.insert('fact_order_items',self.item(3,product_category_name=None,price='1.00'))
        rows={r['category_key']:r for r in self.rows('SELECT * FROM v_category_revenue')}
        self.assertEqual(set(rows),{'electronics','furniture','__unknown__'})
        self.money(rows['electronics']['order_value'],'110.00')
        self.money(rows['__unknown__']['gmv'],'1.00')

    def test_21_region(self):
        self.financial_fixture()
        r=self.one('SELECT * FROM v_region_revenue')
        self.assertEqual((r['customer_state'],r['customer_city']),('SP','sao paulo'))
        self.money(r['gmv'],'300.00')
        self.assertEqual(int(r['order_created_count']),1)

    def test_22_delivery_duration(self):
        self.insert('fact_orders',self.order())
        self.insert('fact_deliveries',self.delivery())
        r=self.one('SELECT * FROM v_delivery_performance')
        self.assertAlmostEqual(float(r['delivery_duration_seconds']),345600)
        self.assertAlmostEqual(float(r['shipping_duration_seconds']),259200)
        self.assertEqual(int(r['is_late_delivery']),0)

    def test_23_late_and_missing_estimate(self):
        self.insert('fact_orders',self.order(estimated_delivery_at=None))
        self.insert('fact_deliveries',self.delivery(estimated_delivery_at=None))
        self.assertIsNone(self.scalar('SELECT is_late_delivery FROM v_delivery_performance'))
        self.insert('fact_deliveries',self.delivery(version=2,estimated_delivery_at='2018-08-04 00:00:00'))
        self.assertEqual(int(self.scalar('SELECT is_late_delivery FROM v_delivery_performance')),1)
        self.assertEqual(float(self.scalar('SELECT late_delivery_rate FROM v_metrics_1m WHERE delivery_completed_count=1')),1.0)

    def test_24_timestamp_anomaly(self):
        self.insert('fact_orders',self.order())
        self.insert('fact_deliveries',self.delivery(completed_at='2018-07-31 00:00:00'))
        r=self.one('SELECT * FROM v_delivery_performance')
        self.assertIsNone(r['delivery_duration_seconds'])
        self.assertIsNone(r['shipping_duration_seconds'])
        self.assertEqual(int(r['has_timestamp_anomaly']),1)

    def test_25_seller_attribution(self):
        self.financial_fixture()
        self.insert('fact_order_items',self.item(3,seller_id='seller_002'))
        self.insert('fact_deliveries',self.delivery())
        rows=self.rows('SELECT * FROM v_seller_delivery_performance ORDER BY seller_id')
        self.assertEqual([r['seller_id'] for r in rows],['seller_001','seller_002'])
        self.assertEqual([int(r['delivered_order_count']) for r in rows],[1,1])

    # CI-18 / CI-19 / CI-20 / CI-21
    def test_26_batch_status(self):
        row=dict(batch_id=self.batch,batch_name='fixture',status='running',started_at=CREATED,source_bucket='olist-raw-events',version=1)
        self.insert('batch_runs',row)
        self.insert('batch_runs',dict(row,status='completed',completed_at=APPROVED,version=2))
        self.assertEqual(self.count('v_batch_runs'),1)
        self.assertEqual(self.scalar('SELECT status FROM v_batch_runs'),'completed')

    def test_26a_batch_constraints(self):
        row=dict(batch_id=self.batch,batch_name='fixture',status='running',started_at=CREATED,source_bucket='olist-raw-events',version=1)
        self.reject('batch_runs',dict(row,status='completed'),'batch_completion_valid')
        self.reject('batch_runs',dict(row,version=0),'batch_version_valid')

    def test_26b_conflict_audit(self):
        raw=self.raw()
        self.insert('raw_events',raw)
        row=dict(event_id=raw['event_id'],existing_content_hash=raw['business_content_hash'],incoming_content_hash='a'*64,incoming_event_json=raw['raw_event_json'],source_bucket=raw['source_bucket'],source_object_key=raw['source_object_key'],batch_id=self.batch,conflict_reason='hash_mismatch',resolution_status='unresolved',version=1)
        self.insert('event_conflicts',row)
        self.assertEqual(self.count('event_conflicts'),1)
        self.reject('event_conflicts',dict(row,incoming_content_hash=row['existing_content_hash']),'conflict_hashes_different')
        self.reject('event_conflicts',dict(row,resolution_status='resolved'),'conflict_resolution_valid')

    def test_27_fact_replay(self):
        self.financial_fixture()
        before=self.rows('SELECT * FROM v_metrics_1m ORDER BY window_start_epoch')
        self.insert('fact_order_items',self.item(version=2))
        self.insert('fact_orders',self.order(version=2))
        self.assertEqual(self.rows('SELECT * FROM v_metrics_1m ORDER BY window_start_epoch'),before)

    def test_28_centavos_contract(self):
        self.financial_fixture()
        r=self.one('SELECT gmv, freight_value, payment_total FROM v_order_financials')
        self.assertEqual([int(Decimal(str(r[k]))*100) for k in ('gmv','freight_value','payment_total')],[30000,3000,33000])

    def test_29_reinitialization_preserves_data(self):
        self.financial_fixture()
        before=self.rows('SELECT * FROM v_order_financials')
        self.cli(self.schema,multi=True)
        self.assertEqual(self.rows('SELECT * FROM v_order_financials'),before)
        self.assertEqual(self.count('schema_metadata'),8)


if __name__ == '__main__':
    unittest.main(verbosity=2)
