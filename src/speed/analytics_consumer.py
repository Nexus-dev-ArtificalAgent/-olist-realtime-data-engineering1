"""Olist streaming consumer v1.2.0. Single writer, SQLite before Kafka commit.
Run from project root: python -m src.speed.analytics_consumer.
Unexpected invalid data fails closed; approved exclusions are durable.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import logging
import re
import signal
import sqlite3
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
from uuid import UUID
from src.common.config import load_config
from src.common import event_schema as es

LOG = logging.getLogger('olist.speed')
VERSION = '1.2.0'
FIELDS = set('event_id event_type schema_version order_id event_time source_timestamp timestamp_source timestamp_is_proxy source_timezone timestamp_status producer_time replay_run_id payload'.split())
SOURCES = dict(zip(('order.created','order.approved','payment.recorded','delivery.dispatched','delivery.completed'), ('order_purchase_timestamp','order_approved_at','order_approved_at','order_delivered_carrier_date','order_delivered_customer_date')))


def local_time(raw, zone):
    if not raw:
        return None, 'missing'
    try:
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is not None:
            return None, 'invalid'
        candidates = [dt.replace(tzinfo=zone, fold=f).astimezone(timezone.utc) for f in (0,1)]
        valid = [x for x in candidates if x.astimezone(zone).replace(tzinfo=None)==dt]
        if not valid:
            return None, 'nonexistent'
        return es.format_timestamp(valid[0]), 'ambiguous_fold_0' if len(set(valid))==2 else 'valid'
    except (ValueError, OverflowError):
        return None, 'invalid'


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def transform(raw, topic, key, contract):
    require(isinstance(raw, bytes) and len(raw)<=900000, 'Invalid raw size')
    r=json.loads(raw.decode('utf-8'), object_pairs_hook=es.reject_duplicate_json_keys, parse_constant=es.reject_json_constant)
    require(set(r)==FIELDS and r['schema_version']=='raw-1.0.0','Raw envelope mismatch')
    k=r['event_type']; p=r['payload']; oid=r['order_id']; eid=r['event_id']
    require(topic==es.get_event_topic(k) and key==oid.encode(), 'Kafka routing mismatch')
    require(p['order_id']==oid and r['timestamp_source']==SOURCES[k] and r['timestamp_is_proxy'] is (k=='payment.recorded'), 'Raw identity/source mismatch')
    UUID(r['replay_run_id']); es.normalize_timestamp(r['producer_time'],field_name='producer_time')
    require(r['source_timezone']==contract['source_timezone'],'Source timezone mismatch')
    zone=ZoneInfo(contract['source_timezone']); t,status=local_time(r['source_timestamp'],zone)
    require(t==r['event_time'] and status==r['timestamp_status'],'Timestamp mismatch')
    out={'order_id':oid,'customer_id':p['customer_id']}; notes=[]; mapping=None
    if k=='payment.recorded':
        pay=p['payment']; require(pay['order_id']==oid,'Payment order mismatch')
        out.update(payment_sequential=int(pay['payment_sequential']),payment_type=pay['payment_type'],payment_installments=int(pay['payment_installments']),payment_value=pay['payment_value'],timestamp_source='order_approved_at',timestamp_is_proxy=True)
    require(es.generate_event_id(k,out)==eid,'Event identity mismatch')
    if status in ('invalid','nonexistent'):
        return r,None,[( 'DEP-03' if status=='nonexistent' else 'DEP-04','quarantined',status)],None
    if t is None:
        return r,None,[('DEP-06' if k=='payment.recorded' else 'DEP-07','excluded','Missing source timestamp')],None
    if status=='ambiguous_fold_0': notes.append(('DEP-02','normalized','Source timestamp interpreted with fold=0'))
    if k in ('order.created','delivery.completed'):
        estimate, st=local_time(p['estimated_delivery_date'],zone)
        require(st not in ('invalid','nonexistent'),'Invalid estimated delivery timestamp')
        out['estimated_delivery_date']=estimate
        if st=='ambiguous_fold_0' and status!='ambiguous_fold_0': notes.append(('DEP-02','normalized','Estimate interpreted with fold=0'))
    if k=='order.created':
        c=p['customer']
        if c is None:
            return r,None,notes+[('DEP-05','quarantined','Missing customer reference')],None
        require(c['customer_id']==p['customer_id'],'Customer reference mismatch')
        original=c['customer_unique_id']; normalized=original
        if re.fullmatch(r'"[a-f0-9]{32}"',original):
            normalized=original[1:-1]; notes.append(('DEP-01','normalized','Removed literal surrounding quotes'))
        mapping=(normalized,original)
        out.update(customer_unique_id=normalized,customer_city=c['customer_city'],customer_state=c['customer_state'],items=[])
        for item in p['items']:
            product=item['product']; require(item['order_id']==oid and product is not None and product['product_id']==item['product_id'],'Item reference mismatch')
            out['items'].append(dict(order_item_id=int(item['order_item_id']),product_id=item['product_id'],seller_id=item['seller_id'],product_category_name=product['product_category_name'] or None,price=item['price'],freight_value=item['freight_value']))
    event=es.create_event(event_type=k,event_time=t,producer_time=r['producer_time'],payload=out)
    return r,event,notes,mapping


def cents(v): return int(Decimal(v)*100)
def minute(t): return int(es.normalize_timestamp(t,field_name='window').timestamp())//60*60


def increment(db,table,keys,values):
    # Identifiers are internal constants, never taken from messages.
    cols=list(keys)+list(values)
    db.execute(f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join('?' for _ in cols)}) ON CONFLICT ({','.join(keys)}) DO UPDATE SET "+','.join(f'{c}={table}.{c}+excluded.{c}' for c in values)+",updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')",tuple(keys.values())+tuple(values.values()))


def business(db,e):
    p=e.payload; oid=e.order_id; k=e.event_type.value; t=es.format_timestamp(e.event_time); w=minute(t); eid=e.event_id
    db.execute('INSERT INTO orders(order_id,customer_id) VALUES (?,?) ON CONFLICT(order_id) DO NOTHING',(oid,p['customer_id']))
    order=db.execute('SELECT customer_id,estimated_delivery_at FROM orders WHERE order_id=?',(oid,)).fetchone()
    require(order[0]==p['customer_id'],'Conflicting order customer')
    m={}
    if k=='order.created':
        est=p['estimated_delivery_date']; db.execute('UPDATE orders SET customer_unique_id=?,customer_city=?,customer_state=?,order_created_at=?,estimated_delivery_at=?,created_event_id=?,has_order_created=1 WHERE order_id=?',(p['customer_unique_id'],p['customer_city'],p['customer_state'],t,est,eid,oid))
        g=f=0
        for i in p['items']:
            a,b=cents(i['price']),cents(i['freight_value']); g+=a; f+=b
            db.execute('INSERT INTO order_items(order_id,order_item_id,product_id,seller_id,product_category_name,price_cents,freight_cents,source_event_id) VALUES (?,?,?,?,?,?,?,?)',(oid,i['order_item_id'],i['product_id'],i['seller_id'],i['product_category_name'],a,b,eid))
        m=dict(order_created_count=1,order_item_count=len(p['items']),gmv_cents=g,freight_cents=f)
        increment(db,'metrics_1m',dict(window_start=w),m)
        for i in p['items']:
            increment(db,'category_metrics_1m',dict(window_start=w,category_key=i['product_category_name'] or '__unknown__'),dict(order_item_count=1,gmv_cents=cents(i['price']),freight_cents=cents(i['freight_value'])))
        increment(db,'region_metrics_1m',dict(window_start=w,customer_state=p['customer_state'],customer_city=p['customer_city']),m)
        d=db.execute('SELECT completed_at,estimated_delivery_at FROM deliveries WHERE order_id=?',(oid,)).fetchone()
        if d and d[0] and not d[1] and not order[1] and est:
            db.execute('UPDATE metrics_1m SET delivery_with_estimate_count=delivery_with_estimate_count+1,late_delivery_count=late_delivery_count+? WHERE window_start=?',(int(d[0]>est),minute(d[0])))
    elif k=='order.approved':
        db.execute('UPDATE orders SET order_approved_at=?,approved_event_id=?,has_order_approved=1 WHERE order_id=?',(t,eid,oid)); m=dict(order_approved_count=1)
    elif k=='payment.recorded':
        amount=cents(p['payment_value']); db.execute('INSERT INTO payments(order_id,payment_sequential,payment_type,payment_installments,payment_value_cents,payment_event_time,source_event_id) VALUES (?,?,?,?,?,?,?)',(oid,p['payment_sequential'],p['payment_type'],p['payment_installments'],amount,t,eid)); m=dict(payment_record_count=1,payment_total_cents=amount)
    elif k=='delivery.dispatched':
        db.execute('INSERT INTO deliveries(order_id,dispatched_at,dispatched_event_id) VALUES (?,?,?) ON CONFLICT(order_id) DO UPDATE SET dispatched_at=excluded.dispatched_at,dispatched_event_id=excluded.dispatched_event_id',(oid,t,eid)); m=dict(delivery_dispatched_count=1)
    else:
        est=p['estimated_delivery_date']; db.execute('INSERT INTO deliveries(order_id,completed_at,completed_event_id,estimated_delivery_at) VALUES (?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET completed_at=excluded.completed_at,completed_event_id=excluded.completed_event_id,estimated_delivery_at=excluded.estimated_delivery_at',(oid,t,eid,est)); est=est or order[1]; m=dict(delivery_completed_count=1,delivery_with_estimate_count=int(est is not None),late_delivery_count=int(est is not None and t>est))
    if k!='order.created': increment(db,'metrics_1m',dict(window_start=w),m)
    db.execute("UPDATE orders SET updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE order_id=?",(oid,))


def process(db,msg,group,contract):
    topic,part,offset=msg.topic(),msg.partition(),msg.offset(); raw=msg.value()
    cp=db.execute('SELECT next_offset FROM consumer_checkpoints WHERE consumer_group=? AND kafka_topic=? AND kafka_partition=?',(group,topic,part)).fetchone()
    if cp and offset<cp[0]: return 'replayed_offset'
    require(offset==(cp[0] if cp else 0),'Offset gap: refusing to skip data')
    r,e,notes,mapping=transform(raw,topic,msg.key(),contract)
    last=None; t=None; result='excluded'
    if e:
        h=hashlib.sha256(es.canonical_business_content(e).encode('utf-8')).hexdigest()
        existing=db.execute('SELECT business_content_hash FROM processed_events WHERE event_id=?',(e.event_id,)).fetchone()
        if existing and existing[0]!=h:
            db.execute('INSERT INTO event_conflicts(event_id,existing_content_hash,incoming_content_hash,incoming_event_json,kafka_topic,kafka_partition,kafka_offset,conflict_reason) VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(kafka_topic,kafka_partition,kafka_offset) DO NOTHING',(e.event_id,existing[0],h,e.to_json(),topic,part,offset,'Business content mismatch'))
            return 'conflict'
        if mapping:
            old=db.execute('SELECT raw_id FROM customer_identity_map WHERE canonical_id=?',(mapping[0],)).fetchone()
            require(not old or old[0]==mapping[1],'Customer normalization collision')
            db.execute('INSERT INTO customer_identity_map VALUES (?,?) ON CONFLICT(canonical_id) DO NOTHING',mapping)
        last=e.event_id; t=es.format_timestamp(e.event_time)
        if not existing:
            db.execute('INSERT INTO processed_events(event_id,event_type,order_id,event_time,producer_time,schema_version,business_content_hash,kafka_topic,kafka_partition,kafka_offset) VALUES (?,?,?,?,?,?,?,?,?,?)',(last,e.event_type.value,e.order_id,t,es.format_timestamp(e.producer_time),e.schema_version,h,topic,part,offset)); business(db,e); result='accepted'
        else: result='duplicate'
    for code,disposition,reason in notes:
        db.execute('INSERT INTO event_exceptions(kafka_topic,kafka_partition,kafka_offset,policy_code,disposition,event_id,reason,raw_message) VALUES (?,?,?,?,?,?,?,?)',(topic,part,offset,code,disposition,r['event_id'],reason,raw))
    db.execute('''INSERT INTO consumer_checkpoints(consumer_group,kafka_topic,kafka_partition,next_offset,last_event_id,max_event_time) VALUES (?,?,?,?,?,?) ON CONFLICT(consumer_group,kafka_topic,kafka_partition) DO UPDATE SET next_offset=excluded.next_offset,last_event_id=coalesce(excluded.last_event_id,consumer_checkpoints.last_event_id),max_event_time=CASE WHEN consumer_checkpoints.max_event_time IS NULL OR excluded.max_event_time>consumer_checkpoints.max_event_time THEN excluded.max_event_time ELSE consumer_checkpoints.max_event_time END,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')''',(group,topic,part,offset+1,last,t))
    return result


def main():
    from confluent_kafka import Consumer, TopicPartition
    from collections import Counter
    parser=argparse.ArgumentParser(description=__doc__); parser.add_argument('--contract',type=Path); parser.add_argument('--no-metrics',action='store_true'); args=parser.parse_args()
    cfg=load_config(require_sqlite=True); sc=cfg.require_sqlite(); contract=json.loads((args.contract or cfg.project.docs_dir/'dataset_contract.json').read_text(encoding='utf-8-sig'))
    require(contract['status']=='FROZEN' and contract['contract_version']=='1.0.0' and contract['ambiguous_fold']==0,'Unsupported contract')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s'); stop=threading.Event()
    LOG.info('Analytics Consumer v%s starting', VERSION)
    for sig in (signal.SIGINT,signal.SIGTERM): signal.signal(sig,lambda *_:stop.set())
    sc.database_path.parent.mkdir(parents=True,exist_ok=True); db=sqlite3.connect(**sc.connection_options()); consumer=None; counts=Counter(); metric=None; processing=transaction=commit_latency=fatal=last_success=None
    try:
        db.execute('PRAGMA foreign_keys=ON'); db.execute('PRAGMA journal_mode=WAL'); db.execute('PRAGMA synchronous=FULL')
        require(db.execute('PRAGMA user_version').fetchone()[0]==10100,'Apply SQLite init.sql v1.1.0 first')
        require(not db.execute("SELECT 1 FROM event_conflicts WHERE resolution_status='unresolved' LIMIT 1").fetchone(),'Unresolved event conflict')
        LOG.info('SQLite ready: %s (schema 1.1.0)', sc.database_path)
        if cfg.metrics.enabled and not args.no_metrics:
            from prometheus_client import Counter as PromCounter, Gauge, Histogram, start_http_server
            metric=PromCounter('olist_speed_messages_total','Durably handled Kafka messages',['outcome'])
            for outcome in ('accepted', 'duplicate', 'excluded', 'replayed_offset'):
                metric.labels(outcome)
            processing=Histogram('olist_speed_processing_seconds','Successful message handling including SQLite and Kafka commit')
            transaction=Histogram('olist_speed_sqlite_transaction_seconds','Successful SQLite transaction duration')
            commit_latency=Histogram('olist_speed_kafka_commit_seconds','Successful Kafka commit duration')
            fatal=PromCounter('olist_speed_fatal_errors_total','Fatal streaming errors')
            last_success=Gauge('olist_speed_last_success_timestamp_seconds','Last durable message handling Unix time')
            start_http_server(cfg.metrics.analytics_consumer_port)
            LOG.info('Metrics endpoint started on port %s', cfg.metrics.analytics_consumer_port)
        else:
            LOG.info('Metrics endpoint disabled')
        group=cfg.kafka.analytics_consumer_group; consumer=Consumer(cfg.kafka.consumer_options(group)); topics=cfg.kafka.topics.all_topics()
        LOG.info('Kafka group=%s topics=%s', group, ', '.join(topics))
        def assigned(c, partitions):
            committed=c.committed(partitions,timeout=10)
            for p in committed:
                row=db.execute('SELECT next_offset FROM consumer_checkpoints WHERE consumer_group=? AND kafka_topic=? AND kafka_partition=?',(group,p.topic,p.partition)).fetchone(); expected=row[0] if row else 0
                low,high=c.get_watermark_offsets(p,timeout=10)
                require(low<=expected<=high and (p.offset<0 or p.offset<=expected),'Kafka/SQLite checkpoint mismatch')
                p.offset=expected
            c.assign(committed)
            LOG.info('Assigned %d partitions: %s', len(committed), ', '.join(f'{p.topic}:{p.partition}@{p.offset}' for p in committed))
        consumer.subscribe(list(topics),on_assign=assigned)
        LOG.info('Subscribed; polling for incoming events')
        started=time.monotonic(); last_report=started; reported=0
        while not stop.is_set():
            msg=consumer.poll(cfg.processing.poll_timeout_seconds)
            if msg is None:
                now=time.monotonic()
                if now-last_report>=30 or sum(counts.values())!=reported:
                    reported=sum(counts.values()); last_report=now
                    LOG.info('Polling idle | processed=%d | outcomes=%s', reported, dict(counts))
                continue
            if msg.error(): raise RuntimeError(str(msg.error()))
            message_started=time.monotonic()
            with db:
                result=process(db,msg,group,contract)
            if transaction is not None: transaction.observe(time.monotonic()-message_started)
            if result=='conflict': raise RuntimeError('Durable event conflict; stopped without committing offset')
            commit_started=time.monotonic()
            committed=consumer.commit(message=msg,asynchronous=False)
            require(all(p.error is None for p in committed),'Kafka offset commit failed')
            counts[result]+=1
            if metric is not None:
                metric.labels(result).inc()
                commit_latency.observe(time.monotonic()-commit_started)
                processing.observe(time.monotonic()-message_started)
                last_success.set(time.time())
            total=sum(counts.values()); now=time.monotonic()
            if total==1 or total%25==0 and total<=100 or total%1000==0 or now-last_report>=30:
                LOG.info('Processed=%d | outcomes=%s | average=%.2f messages/s', total, dict(counts), total/max(now-started,0.001))
                last_report=now; reported=total
        LOG.info('Shutdown requested; leaving polling loop')
        return 0
    except Exception:
        if fatal is not None: fatal.inc()
        LOG.exception('Streaming stopped; uncommitted message will replay'); return 1
    finally:
        if consumer is not None:
            consumer.close()
            LOG.info('Kafka consumer closed')
        db.close()
        LOG.info('SQLite connection closed')
        LOG.info('Final counts: %s',dict(counts))

if __name__=='__main__': raise SystemExit(main())
