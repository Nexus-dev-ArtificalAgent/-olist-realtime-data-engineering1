"""Olist Batch ETL V1.0.0. Single writer, full archive scan, repairable fact snapshots.
Run: python -m src.batch.batch_processor [--dry-run]
Never modifies Kafka, SQLite or MinIO. Keep archive history intact.
"""
from __future__ import annotations

import argparse
import base64
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
import gzip
import hashlib
import json
import logging
from pathlib import Path
import re
import time
from uuid import uuid4

from src.common.config import get_config
from src.common import event_schema as es
# Share the existing pure normalization function; no streaming process is started.
from src.speed.analytics_consumer import transform
from src.batch.raw_event_consumer import encode, object_key

VERSION = '1.0.0'
LOG = logging.getLogger('olist.batch.etl')
RAW = 'event_id event_type event_time producer_time schema_version order_id customer_id payload_json raw_event_json business_content_hash kafka_topic kafka_partition kafka_offset source_bucket source_object_key source_object_etag batch_id'.split()
COLS = {
    'fact_orders': 'order_id customer_id customer_unique_id customer_city customer_state order_created_at order_approved_at estimated_delivery_at created_event_id approved_event_id has_order_created has_order_approved batch_id version'.split(),
    'fact_order_items': 'order_id order_item_id product_id seller_id product_category_name price freight_value order_created_at source_event_id batch_id version'.split(),
    'fact_payments': 'order_id payment_sequential payment_type payment_installments payment_value payment_event_time timestamp_source timestamp_is_proxy source_event_id batch_id version'.split(),
    'fact_deliveries': 'order_id dispatched_at completed_at estimated_delivery_at dispatched_event_id completed_event_id batch_id version'.split(),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def now():
    return datetime.now(timezone.utc)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def dumps(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def loads(value):
    return json.loads(value, object_pairs_hook=es.reject_duplicate_json_keys, parse_constant=es.reject_json_constant)


def decode(value):
    return None if value is None else base64.b64decode(value, validate=True)


def timestamp(value):
    return None if value is None else es.normalize_timestamp(value, field_name='fact timestamp')


def insert(ch, table, columns, rows, size):
    for start in range(0, len(rows), size):
        ch.insert(table, rows[start:start + size], column_names=columns)


def archive_records(client, bucket, objects):
    for obj in objects:
        key = obj.object_name
        stat = client.stat_object(bucket, key)
        response = client.get_object(bucket, key)
        try:
            data = response.read()
        finally:
            response.close()
            response.release_conn()
        metadata = {k.lower(): v for k, v in (stat.metadata or {}).items()}
        def meta(name):
            return metadata.get('x-amz-meta-' + name) or metadata.get(name)
        require(stat.etag == obj.etag and len(data) == stat.size, f'Object changed: {key}')
        require(meta('sha256') == digest(data), f'Object checksum mismatch: {key}')
        rows = [loads(line) for line in gzip.decompress(data).splitlines()]
        require(bool(rows), f'Empty object: {key}')
        require(meta('record-sha256') == encode(rows)[1], f'Record checksum mismatch: {key}')
        require(object_key(rows) == key, f'Object path mismatch: {key}')
        first = rows[0]['kafka']
        previous = first['offset'] - 1
        for row in rows:
            k = row['kafka']
            require(row['storage_schema_version'] == VERSION and row['value_encoding'] == 'base64', 'Storage schema mismatch')
            require(k['topic'] == first['topic'] and k['partition'] == first['partition'] and k['offset'] == previous + 1, f'Invalid object offset sequence: {key}')
            require(k['partition'] >= 0 and k['offset'] >= 0, 'Negative Kafka identity')
            previous = k['offset']
            yield row, key, stat.etag or ''
        LOG.info('Verified object %s records=%d', key, len(rows))


def build_facts(events, batch_id, version):
    facts = {table: [] for table in COLS}
    grouped = defaultdict(dict)
    for event in events:
        p = event.payload
        k = event.event_type.value
        identity = (k, p['payment_sequential']) if k == 'payment.recorded' else (k, 0)
        require(identity not in grouped[event.order_id], 'Duplicate logical fact identity')
        grouped[event.order_id][identity] = event
    for oid, group in sorted(grouped.items()):
        customers = {e.payload['customer_id'] for e in group.values()}
        require(len(customers) == 1, f'Conflicting order customer: {oid}')
        def get(kind): return group.get((kind, 0))
        created, approved = get('order.created'), get('order.approved')
        dispatched, completed = get('delivery.dispatched'), get('delivery.completed')
        p = created.payload if created else {}
        def t(e): return e.event_time if e else None
        def eid(e): return e.event_id if e else None
        estimate = timestamp(p.get('estimated_delivery_date'))
        tail = [batch_id, version]
        facts['fact_orders'].append([oid, next(iter(customers)), p.get('customer_unique_id'), p.get('customer_city'), p.get('customer_state'), t(created), t(approved), estimate, eid(created), eid(approved), int(created is not None), int(approved is not None)] + tail)
        for item in p.get('items', []):
            facts['fact_order_items'].append([oid, item['order_item_id'], item['product_id'], item['seller_id'], item['product_category_name'], Decimal(item['price']), Decimal(item['freight_value']), t(created), eid(created)] + tail)
        for e in group.values():
            if e.event_type.value == 'payment.recorded':
                q = e.payload
                facts['fact_payments'].append([oid, q['payment_sequential'], q['payment_type'], q['payment_installments'], Decimal(q['payment_value']), t(e), q['timestamp_source'], int(q['timestamp_is_proxy']), eid(e)] + tail)
        if dispatched or completed:
            delivery_estimate = timestamp(completed.payload.get('estimated_delivery_date')) if completed else None
            facts['fact_deliveries'].append([oid, t(dispatched), t(completed), delivery_estimate, eid(dispatched), eid(completed)] + tail)
    return facts


def run(cfg, contract, dry_run=False):
    from minio import Minio
    import clickhouse_connect
    mc = cfg.require_minio()
    client = Minio(**mc.client_options())
    bucket = mc.bucket
    ch = clickhouse_connect.get_client(**cfg.require_clickhouse().client_options())
    batch_id = str(uuid4())
    started = now()
    version = time.time_ns() // 1000
    counts = Counter()
    facts = {}
    events = {}
    hashes = {}
    seen = {}
    mappings = {}
    pending = []
    size = cfg.processing.batch_size
    audit_started = False

    def audit(status, error=''):
        times = [e.event_time for e in events.values()]
        values = dict(batch_id=batch_id, batch_name='olist_batch_etl', status=status, started_at=started,
                      completed_at=None if status == 'running' else now(), source_bucket=bucket, source_prefix='raw/',
                      source_object_count=counts['objects'], raw_event_count=counts['raw'], canonical_event_count=len(events),
                      duplicate_event_count=counts['duplicates'], conflicting_event_count=counts['conflicts'], rejected_event_count=counts['rejected'],
                      order_count=len(facts.get('fact_orders', [])), order_item_count=len(facts.get('fact_order_items', [])),
                      payment_count=len(facts.get('fact_payments', [])), delivery_count=len(facts.get('fact_deliveries', [])),
                      min_event_time=min(times, default=None), max_event_time=max(times, default=None), error_message=error[:2000],
                      version=version if status == 'running' else version + 1)
        ch.insert('batch_runs', [list(values.values())], column_names=list(values))

    def conflict(e, old, new, key):
        counts['conflicts'] += 1
        if not dry_run:
            columns = 'event_id existing_content_hash incoming_content_hash incoming_event_json source_bucket source_object_key batch_id conflict_reason version'.split()
            ch.insert('event_conflicts', [[e.event_id, old, new, e.to_json(), bucket, key, batch_id, 'Business content mismatch', version]], column_names=columns)
        raise ValueError(f'Business content conflict: {e.event_id}')

    try:
        metadata = dict(ch.query('SELECT metadata_key, metadata_value FROM schema_metadata FINAL').result_rows)
        require(metadata.get('schema_version') == VERSION and metadata.get('event_schema_version') == VERSION and metadata.get('timestamp_standard') == 'UTC', 'Warehouse schema mismatch')
        # Versions must exceed existing snapshots, even if the local clock moves backwards.
        for table in COLS:
            version = max(version, int(ch.query(f'SELECT max(version) FROM {table}').result_rows[0][0]) + 1)
        if not dry_run:
            audit('running')
            audit_started = True
        existing = {}
        existing_hashes = {}
        for topic, part, offset, eid, h, raw in ch.query('SELECT kafka_topic,kafka_partition,kafka_offset,event_id,business_content_hash,raw_event_json FROM raw_events').result_rows:
            identity = (topic, part, offset)
            value = (str(eid), h, raw)
            require(identity not in existing or existing[identity] == value, 'Existing warehouse transport conflict')
            require(str(eid) not in existing_hashes or existing_hashes[str(eid)] == h, 'Existing warehouse business conflict; manual repair required')
            existing[identity] = value
            existing_hashes[str(eid)] = h
        require(client.bucket_exists(bucket), 'Raw bucket missing')
        objects = sorted((o for o in client.list_objects(bucket, prefix='raw/', recursive=True) if o.object_name.endswith('.jsonl.gz')), key=lambda o: o.object_name)
        counts['objects'] = len(objects)
        require(bool(objects), 'No raw objects found')
        offsets = defaultdict(set)
        for row, key, etag in archive_records(client, bucket, objects):
            k = row['kafka']; identity = (k['topic'], k['partition'], k['offset'])
            transport_hash = digest(dumps({a:b for a,b in row.items() if a != 'ingestion_time'}).encode())
            if identity in seen:
                require(seen[identity] == transport_hash, f'Conflicting archived transport: {identity}')
                counts['overlap'] += 1
                continue
            seen[identity] = transport_hash
            offsets[identity[:2]].add(identity[2])
            counts['raw'] += 1
            raw = decode(row['value_base64'])
            try:
                _, e, notes, mapping = transform(raw, k['topic'], decode(k['key_base64']), contract)
            except Exception:
                counts['rejected'] += 1
                LOG.error('Unexpected invalid event at %s', identity)
                raise
            for code, disposition, reason in notes:
                counts[code] += 1
                LOG.info('Policy %s %s at %s: %s', code, disposition, identity, reason)
            if e is None:
                counts['rejected'] += 1
                continue
            if mapping:
                require(mapping[0] not in mappings or mappings[mapping[0]] == mapping[1], 'Customer normalization collision')
                mappings[mapping[0]] = mapping[1]
            h = digest(es.canonical_business_content(e).encode('utf-8'))
            old = hashes.get(e.event_id, existing_hashes.get(e.event_id))
            if old is not None and old != h:
                conflict(e, old, h, key)
            if e.event_id in events:
                counts['duplicates'] += 1
            else:
                events[e.event_id] = e
                hashes[e.event_id] = h
            raw_json = raw.decode('utf-8')
            if identity in existing:
                require(existing[identity] == (e.event_id, h, raw_json), f'Warehouse transport mismatch: {identity}')
                counts['already_loaded'] += 1
            else:
                pending.append([e.event_id, e.event_type.value, e.event_time, e.producer_time, e.schema_version, e.order_id, e.payload['customer_id'], dumps(e.to_dict()['payload']), raw_json, h, *identity, bucket, key, etag, batch_id])
        for partition, values in offsets.items():
            require(min(values) == 0 and len(values) == max(values) + 1, f'Archive offset gap: {partition}')
        require(set(existing).issubset(seen), 'Warehouse contains records absent from archive; refusing partial rebuild')
        facts = build_facts(events.values(), batch_id, version)
        # Refuse stale fact keys that cannot be removed by ReplacingMergeTree.
        for table, columns in COLS.items():
            key_count = 2 if table in ('fact_order_items', 'fact_payments') else 1
            keys = {tuple(row[:key_count]) for row in facts[table]}
            old_keys = set(ch.query(f'SELECT {", ".join(columns[:key_count])} FROM {table} FINAL').result_rows)
            require(old_keys.issubset(keys), f'Stale fact keys in {table}; manual repair required')
        if not dry_run:
            insert(ch, 'raw_events', RAW, pending, size)
            for table, rows in facts.items():
                insert(ch, table, COLS[table], rows, size)
                actual = ch.query(f'SELECT count() FROM {table} FINAL').result_rows[0][0]
                require(actual == len(rows), f'Fact count mismatch: {table}')
            actual = ch.query('SELECT count() FROM v_canonical_events').result_rows[0][0]
            require(actual == len(events), 'Canonical count mismatch')
            audit('completed')
        LOG.info('Batch %s status=%s raw=%d canonical=%d new_raw=%d duplicates=%d rejected=%d overlaps=%d', batch_id, 'DRY_RUN' if dry_run else 'COMPLETED', counts['raw'], len(events), len(pending), counts['duplicates'], counts['rejected'], counts['overlap'])
        for table, rows in facts.items():
            LOG.info('%s: %d', table, len(rows))
        LOG.info('Policy counts: %s', {k:v for k,v in counts.items() if k.startswith('DEP-')})
    except BaseException as exc:
        if audit_started:
            try:
                audit('failed', str(exc))
            except Exception:
                LOG.exception('Could not persist failed batch audit')
        raise
    finally:
        ch.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--contract', type=Path)
    args = parser.parse_args()
    cfg = get_config(require_minio=True, require_clickhouse=True)
    logging.basicConfig(level=cfg.logging.level, format=cfg.logging.log_format)
    try:
        contract = loads((args.contract or cfg.project.docs_dir / 'dataset_contract.json').read_text(encoding='utf-8-sig'))
        require(contract['status'] == 'FROZEN' and contract['contract_version'] == VERSION and contract['ambiguous_fold'] == 0, 'Unsupported dataset contract')
        LOG.info('Batch Processor V%s dry_run=%s', VERSION, args.dry_run)
        run(cfg, contract, args.dry_run)
        return 0
    except KeyboardInterrupt:
        LOG.warning('Batch interrupted; rerun to repair partial writes')
        return 130
    except Exception:
        LOG.exception('Batch failed; inspect audit before rerun')
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
