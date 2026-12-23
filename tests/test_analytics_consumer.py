"""Offline streaming business tests. Run: python -m unittest tests.test_analytics_consumer -v.
No Kafka, production database, CSV or environment changes. Python 3.10+.
"""
import copy
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from uuid import uuid5, UUID
from src.speed import analytics_consumer as ac
from src.common import event_schema as es

ROOT = Path(__file__).resolve().parents[1]
GROUP = 'offline-test'
ZONE = ZoneInfo('America/Sao_Paulo')
SOURCES = {'order.created':'order_purchase_timestamp','order.approved':'order_approved_at','payment.recorded':'order_approved_at','delivery.dispatched':'order_delivered_carrier_date','delivery.completed':'order_delivered_customer_date'}
TIMES = {'order.created':'2017-01-10 10:00:00','order.approved':'2017-01-10 10:01:00','payment.recorded':'2017-01-10 10:01:00','delivery.dispatched':'2017-01-11 10:00:00','delivery.completed':'2017-01-13 10:00:00'}


def event(kind='order.created', oid='order_1', seq=1, stamp=None, status='valid', **changes):
    stamp = TIMES[kind] if stamp is None else stamp
    p = {'order_id':oid,'customer_id':'customer_1'}
    if kind == 'order.created':
        p.update(customer={'customer_id':'customer_1','customer_unique_id':'a'*32,'customer_city':'sao paulo','customer_state':'SP'}, items=[dict(order_id=oid,order_item_id=str(i),product_id=f'product_{i}',seller_id='seller_1',price=str(i*100)+'.00',freight_value=str(i*10)+'.00',product={'product_id':f'product_{i}','product_category_name':'beleza'}) for i in (1,2)])
    if kind in ('order.created','delivery.completed'):
        p['estimated_delivery_date']='2017-01-12 00:00:00'
    if kind == 'payment.recorded':
        p['payment']=dict(order_id=oid,payment_sequential=str(seq),payment_type='credit_card',payment_installments='1',payment_value='150.00' if seq==1 else '180.00')
    identity=['olist',kind,oid]+([seq] if kind=='payment.recorded' else [])
    eid=str(uuid5(UUID('ed12b812-6137-4b2e-8b30-13c994d69201'),json.dumps(identity,separators=(',',':'))))
    t=None if status in ('missing','invalid','nonexistent') else datetime.fromisoformat(stamp).replace(tzinfo=ZONE,fold=0).astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
    r=dict(event_id=eid,event_type=kind,schema_version='raw-1.0.0',order_id=oid,event_time=t,source_timestamp=stamp,timestamp_source=SOURCES[kind],timestamp_is_proxy=kind=='payment.recorded',source_timezone='America/Sao_Paulo',timestamp_status=status,producer_time='2026-12-22T00:00:00.000000Z',replay_run_id='00000000-0000-4000-8000-000000000001',payload=p)
    r.update(changes)
    return r

class Message:
    def __init__(self,r,offset=0,partition=0,topic=None,key=None,wire=None):
        self.r=r; self.o=offset; self.p=partition
        self.t=topic or es.get_event_topic(r['event_type']); self.k=r['order_id'].encode() if key is None else key
        self.w=json.dumps(r).encode() if wire is None else wire
    def topic(self): return self.t
    def partition(self): return self.p
    def offset(self): return self.o
    def key(self): return self.k
    def value(self): return self.w

class StreamingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.contract=json.loads((ROOT/'docs/dataset_contract.json').read_text(encoding='utf-8-sig'))
        cls.sql=(ROOT/'sqlite/init.sql').read_text(encoding='utf-8-sig')
    def setUp(self):
        temp=tempfile.TemporaryDirectory(); self.addCleanup(temp.cleanup)
        self.db=sqlite3.connect(Path(temp.name)/'test.db'); self.addCleanup(self.db.close)
        self.db.executescript(self.sql)
        self.db.execute('PRAGMA foreign_keys=ON')
    def row(self,sql,args=()): return self.db.execute(sql,args).fetchone()
    def count(self,table): return self.row('SELECT count(*) FROM '+table)[0]
    def send(self,r,offset=None,**kwargs):
        m=Message(r,0,**kwargs)
        if offset is None:
            cp=self.row('SELECT next_offset FROM consumer_checkpoints WHERE consumer_group=? AND kafka_topic=? AND kafka_partition=?',(GROUP,m.topic(),m.partition()))
            offset=cp[0] if cp else 0
        m.o=offset
        with self.db: return ac.process(self.db,m,GROUP,self.contract)
    def assert_empty(self):
        for t in ('processed_events','orders','order_items','payments','deliveries','metrics_1m','category_metrics_1m','region_metrics_1m','event_exceptions','customer_identity_map','consumer_checkpoints','event_conflicts'):
            self.assertEqual(self.count(t),0,t)
    def test_schema(self):
        self.assertEqual(self.row('PRAGMA user_version'),(10100,)); self.assertEqual(self.row('PRAGMA integrity_check'),('ok',)); self.assertEqual(self.db.execute('PRAGMA foreign_key_check').fetchall(),[])
    def test_all_transforms(self):
        for kind in SOURCES:
            with self.subTest(kind=kind):
                r=event(kind); m=Message(r); _,e,notes,_=ac.transform(m.value(),m.topic(),m.key(),self.contract)
                self.assertEqual(e.event_id,r['event_id']); self.assertEqual(e.event_type.value,kind); self.assertEqual(es.format_timestamp(e.event_time),r['event_time']); self.assertEqual(notes,[])
    def test_invalid_envelope(self):
        for field,value in [('schema_version','1.0.0'),('event_id','bad'),('event_time','2017-01-01T00:00:00Z'),('timestamp_source','bad'),('timestamp_is_proxy',True),('source_timezone','UTC'),('replay_run_id','bad'),('producer_time','bad'),('timestamp_status','missing')]:
            with self.subTest(field=field):
                with self.assertRaises(ValueError): self.send(event(**{field:value}))
                self.assert_empty()
    def test_invalid_wire(self):
        for wire in (b'not json',b'\xff',b'{"x":1,"x":2}',b'{"x":NaN}',b'x'*900001):
            with self.subTest(wire=wire[:20]):
                with self.assertRaises(ValueError): self.send(event(),wire=wire)
                self.assert_empty()
    def test_routing(self):
        for kw in ({'topic':'payment-events'},{'key':b'wrong'},{'topic':'test-order-events'}):
            with self.subTest(kw=kw):
                with self.assertRaises(ValueError): self.send(event(),**kw)
                self.assert_empty()
    def test_bad_references(self):
        for field in ('customer','item','product','payment'):
            with self.subTest(field=field):
                r=event('payment.recorded' if field=='payment' else 'order.created'); p=r['payload']
                if field=='customer': p['customer']['customer_id']='wrong'
                elif field=='item': p['items'][0]['order_id']='wrong'
                elif field=='product': p['items'][0]['product']=None
                else: p['payment']['order_id']='wrong'
                with self.assertRaises(ValueError): self.send(r)
                self.assert_empty()
    def test_money_validation(self):
        for v in ('-1','NaN','1.001','Infinity'):
            with self.subTest(v=v):
                r=event(); r['payload']['items'][0]['price']=v
                with self.assertRaises(ValueError): self.send(r)
                self.assert_empty()
    def test_created(self):
        self.assertEqual(self.send(event()),'accepted'); self.assertEqual(self.row('SELECT has_order_created,customer_state FROM orders'),(1,'SP')); self.assertEqual(self.count('order_items'),2)
        self.assertEqual(self.row('SELECT sum(order_created_count),sum(order_item_count),sum(gmv_cents),sum(freight_cents) FROM metrics_1m'),(1,2,30000,3000))
        self.assertEqual(self.row('SELECT sum(gmv_cents),sum(freight_cents) FROM category_metrics_1m'),(30000,3000)); self.assertEqual(self.row('SELECT sum(gmv_cents),sum(order_created_count) FROM region_metrics_1m'),(30000,1))
    def test_approved_placeholder(self):
        self.send(event('order.approved')); self.assertEqual(self.row('SELECT has_order_created,has_order_approved FROM orders'),(0,1))
    def test_payment_placeholder(self):
        self.send(event('payment.recorded')); self.assertEqual(self.row('SELECT payment_value_cents FROM payments'),(15000,)); self.assertEqual(self.row('SELECT has_order_created FROM orders'),(0,))
    def test_dispatched(self):
        r=event('delivery.dispatched'); self.send(r); self.assertEqual(self.row('SELECT dispatched_at FROM deliveries'),(r['event_time'],))
    def test_completed(self):
        self.send(event('delivery.completed')); self.assertEqual(self.row('SELECT delivery_completed_count,delivery_with_estimate_count,late_delivery_count FROM metrics_1m'),(1,1,1))
    def test_financial_and_out_of_order(self):
        for kind in ('payment.recorded','delivery.completed','order.approved','delivery.dispatched','order.created'): self.assertEqual(self.send(event(kind)),'accepted')
        self.send(event('payment.recorded',seq=2))
        self.assertEqual(self.row('SELECT order_item_count,payment_record_count,gmv_cents,freight_cents,order_value_cents,payment_total_cents FROM v_order_financials'),(2,2,30000,3000,33000,33000))
        self.assertEqual(self.row('SELECT sum(order_created_count),sum(order_approved_count),sum(payment_record_count),sum(delivery_dispatched_count),sum(delivery_completed_count),sum(late_delivery_count) FROM metrics_1m'),(1,1,2,1,1,1))
        self.assertEqual(self.count('processed_events'),6)
        self.assertEqual(self.row('SELECT sum(gmv_cents),sum(payment_total_cents) FROM v_metrics_5m'),(30000,33000))
    def test_late_backfill(self):
        r=event('delivery.completed'); r['payload']['estimated_delivery_date']=''; self.send(r)
        self.assertEqual(self.row('SELECT sum(delivery_with_estimate_count) FROM metrics_1m'),(0,)); self.send(event())
        self.assertEqual(self.row('SELECT sum(delivery_with_estimate_count),sum(late_delivery_count) FROM metrics_1m'),(1,1)); self.assertEqual(self.row('SELECT is_late_delivery FROM v_delivery_performance'),(1,))
    def test_null_category(self):
        r=event(); r['payload']['items'][0]['product']['product_category_name']=''; self.send(r)
        self.assertEqual(self.row('SELECT product_category_name FROM order_items WHERE order_item_id=1'),(None,)); self.assertEqual(self.row("SELECT gmv_cents FROM category_metrics_1m WHERE category_key='__unknown__'"),(10000,))
    def test_normalization(self):
        r=event(); r['payload']['customer']['customer_unique_id']='"'+'a'*32+'"'; self.send(r)
        self.assertEqual(self.row('SELECT canonical_id,raw_id FROM customer_identity_map'),('a'*32,'"'+'a'*32+'"')); self.assertEqual(self.row('SELECT policy_code,disposition,raw_message FROM event_exceptions'),('DEP-01','normalized',Message(r).value()))
    def test_collision(self):
        self.send(event()); r=event(oid='order_2'); r['payload']['customer']['customer_unique_id']='"'+'a'*32+'"'
        with self.assertRaisesRegex(ValueError,'collision'): self.send(r)
        self.assertEqual(self.count('orders'),1); self.assertEqual(self.row('SELECT next_offset FROM consumer_checkpoints'),(1,))
    def test_ambiguous(self):
        r=event(stamp='2018-02-17 23:05:57',status='ambiguous_fold_0'); self.send(r)
        self.assertEqual(self.row('SELECT event_time FROM processed_events'),('2018-02-18T01:05:57.000000Z',)); self.assertEqual(self.row('SELECT policy_code FROM event_exceptions'),('DEP-02',))
    def test_exceptions(self):
        cases=[(event('payment.recorded',stamp='',status='missing'),'DEP-06','excluded'),(event('order.approved',stamp='',status='missing'),'DEP-07','excluded'),(event('delivery.dispatched',stamp='2017-10-15 00:30:00',status='nonexistent'),'DEP-03','quarantined'),(event('delivery.completed',stamp='bad',status='invalid'),'DEP-04','quarantined')]
        r=event(); r['payload']['customer']=None; cases.append((r,'DEP-05','quarantined'))
        for r,code,disposition in cases:
            with self.subTest(code=code):
                self.assertEqual(self.send(r),'excluded'); self.assertEqual(self.row('SELECT disposition,raw_message FROM event_exceptions WHERE policy_code=?',(code,)),(disposition,Message(r).value()))
        self.assertEqual(self.count('processed_events'),0); self.assertEqual(self.count('orders'),0); self.assertEqual(self.row('SELECT sum(next_offset) FROM consumer_checkpoints'),(5,))
    def test_missing_customer_other_events_retained(self):
        r=event(); r['payload']['customer']=None; self.send(r); self.send(event('order.approved')); self.assertEqual(self.row('SELECT has_order_created,has_order_approved FROM orders'),(0,1))
    def test_duplicate(self):
        r=event(); self.send(r); self.assertEqual(self.send(r,offset=0),'replayed_offset'); r['producer_time']='2026-12-22T01:00:00.000000Z'; self.assertEqual(self.send(r),'duplicate'); self.assertEqual(self.count('processed_events'),1); self.assertEqual(self.row('SELECT sum(gmv_cents) FROM metrics_1m'),(30000,)); self.assertEqual(self.row('SELECT next_offset FROM consumer_checkpoints'),(2,))
    def test_conflict(self):
        r=event(); self.send(r); r['payload']['items'][0]['price']='101.00'; self.assertEqual(self.send(r),'conflict'); self.assertEqual(self.count('event_conflicts'),1); self.assertEqual(self.row('SELECT next_offset FROM consumer_checkpoints'),(1,)); self.assertEqual(self.row('SELECT sum(gmv_cents) FROM metrics_1m'),(30000,))
    def test_offset_gap(self):
        with self.assertRaisesRegex(ValueError,'Offset gap'): self.send(event(),offset=1)
        self.assert_empty()
    def test_partition_checkpoints(self):
        self.send(event(),partition=0); self.send(event(oid='order_2'),partition=1); self.assertEqual(self.db.execute('SELECT kafka_partition,next_offset FROM consumer_checkpoints ORDER BY kafka_partition').fetchall(),[(0,1),(1,1)])
    def test_checkpoint_watermark(self):
        r=event('order.approved',stamp='2017-01-20 10:00:00'); self.send(r); self.send(event()); self.assertEqual(self.row('SELECT next_offset,max_event_time FROM consumer_checkpoints'),(2,r['event_time']))
    def test_atomic_rollback(self):
        for table in ('processed_events','orders','order_items','metrics_1m','category_metrics_1m','region_metrics_1m','event_exceptions','consumer_checkpoints','customer_identity_map'):
            with self.subTest(table=table):
                self.db.execute(f"CREATE TRIGGER inject BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'injected'); END")
                r=event(); r['payload']['customer']['customer_unique_id']='"'+'a'*32+'"'
                with self.assertRaisesRegex(sqlite3.IntegrityError,'injected'): self.send(r)
                self.assert_empty(); self.db.execute('DROP TRIGGER inject')
        self.assertEqual(self.send(event()),'accepted')
    def test_chronology_preserved(self):
        r=event('delivery.completed',stamp='2017-01-09 10:00:00'); self.send(r); self.send(event()); self.assertEqual(self.row('SELECT has_timestamp_anomaly,delivery_duration_seconds FROM v_delivery_performance'),(1,None))
    def test_financial_discrepancy_preserved(self):
        self.send(event()); self.send(event('payment.recorded')); self.assertEqual(self.row('SELECT order_value_cents,payment_total_cents FROM v_order_financials'),(33000,15000))
    def test_excluded_replay(self):
        r=event('payment.recorded',stamp='',status='missing'); self.send(r); self.assertEqual(self.send(r,offset=0),'replayed_offset'); self.assertEqual(self.count('event_exceptions'),1)

if __name__=='__main__': unittest.main()
