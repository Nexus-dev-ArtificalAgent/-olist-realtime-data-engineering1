"""Olist raw replay producer. Run: python -m src.producer.replay_producer.
Raw wire v1 is deliberately distinct from canonical event_schema v1.
No business cleaning, filtering of payment rows, or warehouse writes.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import math
import re
import signal
import threading
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid5
from zoneinfo import ZoneInfo

from src.common.config import load_config

VERSION = '1.2.0'
LOG = logging.getLogger('olist.replay')
UTC = timezone.utc
MAX_BYTES = 900_000
FIELDS = {
    'orders': 'order_id customer_id order_purchase_timestamp order_approved_at order_delivered_carrier_date order_delivered_customer_date order_estimated_delivery_date',
    'customers': 'customer_id customer_unique_id customer_city customer_state',
    'products': 'product_id product_category_name',
    'order_items': 'order_id order_item_id product_id seller_id price freight_value shipping_limit_date',
    'order_payments': 'order_id payment_sequential payment_type payment_installments payment_value',
}
LIFECYCLE = [('order.created', 'order_purchase_timestamp'), ('order.approved', 'order_approved_at'), ('delivery.dispatched', 'order_delivered_carrier_date'), ('delivery.completed', 'order_delivered_customer_date')]
RANK = {k: i for i, k in enumerate(('order.created', 'order.approved', 'payment.recorded', 'delivery.dispatched', 'delivery.completed'))}


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')


def utc_text(value):
    return value.isoformat(timespec='microseconds').replace('+00:00', 'Z') if value is not None else None


def scheduling_time(raw, zone):
    """Interpret source time only for scheduling; never overwrite raw fields."""
    if not raw:
        return None, 'missing'
    try:
        local = datetime.fromisoformat(raw)
        if local.tzinfo is not None:
            return None, 'unexpected_offset'
        choices = [local.replace(tzinfo=zone, fold=f).astimezone(UTC) for f in (0, 1)]
        valid = [x for x in choices if x.astimezone(zone).replace(tzinfo=None) == local]
        if not valid:
            return None, 'nonexistent'
        return valid[0], 'ambiguous_fold_0' if len(set(valid)) == 2 else 'valid'
    except (ValueError, OverflowError):
        return None, 'invalid'


def verify_files(cfg, contract):
    for name, spec in contract['source_files'].items():
        path = getattr(cfg.dataset, name + '_path')
        if path.name != spec['file'] or path.stat().st_size != spec['bytes']:
            raise ValueError(f'File name/size mismatch: {name}')
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b''):
                digest.update(block)
        if digest.hexdigest() != spec['sha256']:
            raise ValueError(f'Fingerprint mismatch: {name}')


def read_rows(cfg, contract, name):
    path = getattr(cfg.dataset, name + '_path')
    with path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream, strict=True)
        headers = reader.fieldnames or []
        if len(headers) != len(set(headers)) or not set(FIELDS[name].split()) <= set(headers):
            raise ValueError(f'Invalid headers: {name}')
        rows = []
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f'Malformed CSV: {name}:{reader.line_num}')
            rows.append(row)
    if len(rows) != contract['source_files'][name]['rows']:
        raise ValueError(f'Row count mismatch: {name}')
    return rows


def index(rows, key):
    result = {}
    for row in rows:
        value = row[key]
        if not value or value in result:
            raise ValueError(f'Invalid lookup identity: {key}={value!r}')
        result[value] = row
    return result


@dataclass(frozen=True, slots=True)
class Message:
    topic: str
    key: bytes
    event_id: str
    kind: str
    schedule: datetime | None
    wire: bytes


def prepare(cfg, contract, stop):
    """Preflight all messages before publishing any. Raw values stay strings."""
    if contract['status'] != 'FROZEN' or contract['contract_version'] != '1.0.0':
        raise ValueError('Unsupported dataset contract')
    if cfg.replay.source_timezone != contract['source_timezone'] or contract['ambiguous_fold'] != 0:
        raise ValueError('Scheduling timezone/fold differs from contract')
    verify_files(cfg, contract)
    tables = {name: read_rows(cfg, contract, name) for name in FIELDS}
    orders = index(tables['orders'], 'order_id')
    customers = index(tables['customers'], 'customer_id')
    products = index(tables['products'], 'product_id')
    items, payments = defaultdict(list), defaultdict(list)
    for name, dest in [('order_items', items), ('order_payments', payments)]:
        for row in tables[name]:
            if row['order_id'] not in orders:
                raise ValueError(f'Unexpected orphan in {name}; cannot map without losing source')
            dest[row['order_id']].append(row)
    namespace = UUID(contract['event_identity']['namespace'])
    zone = ZoneInfo(cfg.replay.source_timezone)
    topics = cfg.kafka.topics
    result, seen = [], set()
    counts, timing = Counter(), Counter()
    totals = dict(gmv=Decimal(0), freight=Decimal(0), payment=Decimal(0))

    def emit(kind, order, field, payload, sequence=None):
        oid = order['order_id']
        raw = order[field]
        dt, status = scheduling_time(raw, zone)
        identity = ['olist', kind, oid]
        if sequence is not None:
            # Technical identity only: preserve the original sequence in payload.
            identity.append(int(sequence))
        event_id = str(uuid5(namespace, json.dumps(identity, ensure_ascii=True, separators=(',', ':'))))
        if event_id in seen:
            raise ValueError(f'Unexpected repeated identity: {event_id}; no silent deduplication')
        seen.add(event_id)
        topic = topics.payment_events if kind == 'payment.recorded' else topics.order_events if kind.startswith('order.') else topics.delivery_events
        envelope = dict(event_id=event_id, event_type=kind, schema_version='raw-1.0.0', order_id=oid,
                        event_time=utc_text(dt), source_timestamp=raw, timestamp_source=field,
                        timestamp_is_proxy=kind == 'payment.recorded', source_timezone=zone.key,
                        timestamp_status=status, payload=payload)
        wire = encode(envelope)
        # Reserve space for actual producer_time and replay_run_id.
        if len(wire) + 256 > MAX_BYTES:
            raise ValueError(f'Message too large: {event_id}')
        result.append(Message(topic, oid.encode('utf-8'), event_id, kind, dt, wire))
        counts[kind] += 1
        timing[status] += 1

    for n, order in enumerate(orders.values(), 1):
        if stop.is_set():
            raise InterruptedError('Stopped during preparation')
        oid = order['order_id']
        base = {'order_id': oid, 'customer_id': order['customer_id']}
        for kind, field in LIFECYCLE:
            if kind != 'order.created' and not order[field]:
                continue  # No observed lifecycle transition; not a rejected record.
            payload = dict(base)
            if kind == 'order.created':
                payload['customer'] = customers.get(order['customer_id'])
                payload['items'] = [dict(row, product=products.get(row['product_id'])) for row in items[oid]]
                for row in items[oid]:
                    totals['gmv'] += Decimal(row['price'])
                    totals['freight'] += Decimal(row['freight_value'])
            if kind in ('order.created', 'delivery.completed'):
                payload['estimated_delivery_date'] = order['order_estimated_delivery_date']
            emit(kind, order, field, payload)
        for row in payments[oid]:
            totals['payment'] += Decimal(row['payment_value'])
            emit('payment.recorded', order, 'order_approved_at', dict(base, payment=row), row['payment_sequential'])
        if n % 10000 == 0:
            LOG.info('Prepared %d/%d orders; %d messages', n, len(orders), len(result))
    expected = dict(contract['event_baseline']['candidates'])
    expected['payment.recorded'] += contract['missing_timestamp_counts']['payment.recorded']
    if dict(counts) != expected:
        raise ValueError(f'Raw event count mismatch: {counts} vs {expected}')
    totals['order_value'] = totals['gmv'] + totals['freight']
    if totals != {k: Decimal(v) for k, v in contract['financial_baseline_brl']['raw'].items()}:
        raise ValueError(f'Raw financial baseline mismatch: {totals}')
    verify_files(cfg, contract)
    # Undated observations are transmitted after the timed replay, not assigned fake times.
    result.sort(key=lambda m: (m.schedule is None, m.schedule or datetime.max.replace(tzinfo=UTC), RANK[m.kind], m.key, m.event_id))
    digest = hashlib.sha256()
    for msg in result:
        digest.update(msg.wire + b'\n')
    summary = dict(version=VERSION, status='PREFLIGHT_PASS', messages=len(result), by_type=dict(counts),
                   by_topic=dict(Counter(m.topic for m in result)), timestamp_status=dict(timing),
                   raw_financial_brl={k: str(v) for k, v in totals.items()}, raw_event_set_sha256=digest.hexdigest())
    return result, summary


def parse_bound(value):
    """Require an explicit timezone; bounds are inclusive start, exclusive end."""
    try:
        dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if dt.tzinfo is None or dt.utcoffset() is None:
            raise ValueError('timezone required')
        return dt.astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise argparse.ArgumentTypeError('Use ISO-8601 with UTC Z or explicit offset') from exc


def positive_int(value):
    try:
        number = int(value)
        if number < 1:
            raise ValueError()
        return number
    except ValueError as exc:
        raise argparse.ArgumentTypeError('Expected positive integer') from exc


def select_messages(messages, start_time=None, end_time=None, max_events=None):
    if start_time is not None and end_time is not None and start_time >= end_time:
        raise ValueError('start-time must precede end-time')
    if start_time is not None or end_time is not None:
        messages = [m for m in messages if m.schedule is not None
                    and (start_time is None or m.schedule >= start_time)
                    and (end_time is None or m.schedule < end_time)]
    if max_events is not None:
        messages = messages[:max_events]
    if not messages:
        raise ValueError('Replay selection is empty')
    return messages


def destination_topics(cfg, prefix):
    if prefix and not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,99}', prefix):
        raise ValueError('Invalid topic prefix')
    return {t: f'{prefix}-{t}' if prefix else t for t in cfg.kafka.topics.all_topics()}


def publish(cfg, messages, speed, stop, metrics_enabled, destinations=None):
    destinations = destinations or destination_topics(cfg, None)
    from confluent_kafka import Producer
    from uuid import uuid4
    counters = Counter()
    metric = topic_metric = selected = active = duration = status_metric = latency = None
    if metrics_enabled:
        from prometheus_client import Counter as PromCounter, Gauge, Histogram, start_http_server
        metric = PromCounter('olist_replay_messages_total', 'Replay message outcomes', ['outcome'])
        topic_metric = PromCounter('olist_replay_topic_messages_total', 'Replay outcomes by destination topic', ['topic', 'outcome'])
        selected = Gauge('olist_replay_selected_messages', 'Selected messages')
        active = Gauge('olist_replay_active', 'Replay publishing loop active')
        duration = Gauge('olist_replay_duration_seconds', 'Final publishing duration')
        status_metric = Gauge('olist_replay_result', 'Final replay result (1 PASS, 0 FAILED, -1 INTERRUPTED, NaN pending)')
        latency = Histogram('olist_replay_delivery_seconds', 'Kafka acknowledged delivery latency')
        selected.set(len(messages))
        status_metric.set(float('nan'))
        for outcome in ('queued', 'acknowledged', 'failed'):
            metric.labels(outcome=outcome)
            for topic in destinations.values():
                topic_metric.labels(topic=topic, outcome=outcome)
        start_http_server(cfg.metrics.producer_port)
    def bump(outcome):
        counters[outcome] += 1
        if metric is not None:
            metric.labels(outcome=outcome).inc()
    def delivered(err, msg):
        bump('failed' if err else 'acknowledged')
        if topic_metric is not None:
            topic_metric.labels(topic=msg.topic(), outcome='failed' if err else 'acknowledged').inc()
            if not err and msg.latency() >= 0:
                latency.observe(msg.latency())
        if err:
            LOG.error('Kafka delivery failure: %s', err)
    options = dict(cfg.kafka.producer_options())
    options['allow.auto.create.topics'] = False
    producer = Producer(options)
    metadata = producer.list_topics(timeout=10)
    for topic in destinations.values():
        info = metadata.topics.get(topic)
        if info is None or info.error or len(info.partitions) != cfg.kafka.topics.partitions:
            raise RuntimeError(f'Kafka topic unavailable or partition mismatch: {topic}')
        for partition in info.partitions.values():
            if partition.error or partition.leader < 0 or len(partition.replicas) != cfg.kafka.topics.replication_factor or not partition.isrs:
                raise RuntimeError(f'Kafka partition unavailable: {topic}/{partition.id}')
    run_id = str(uuid4())
    first = next((m.schedule for m in messages if m.schedule is not None), None)
    start = time.monotonic()
    sleep_step = cfg.replay.max_sleep_seconds or 0.1
    error = None
    pending = None
    if active is not None:
        active.set(1)
    try:
        for m in messages:
            if stop.is_set() or counters['failed']:
                break
            if first is not None and m.schedule is not None:
                deadline = start + (m.schedule - first).total_seconds() / speed
                while not stop.is_set() and not counters['failed']:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    producer.poll(0)
                    stop.wait(min(remaining, sleep_step, 0.25))
            if stop.is_set() or counters['failed']:
                break
            body = json.loads(m.wire)
            body.update(producer_time=utc_text(datetime.now(UTC)), replay_run_id=run_id)
            wire = encode(body)
            if len(wire) > MAX_BYTES:
                raise ValueError('Final wire exceeds size limit')
            queue_deadline = time.monotonic() + cfg.replay.producer_flush_timeout_seconds
            while not stop.is_set() and not counters['failed']:
                try:
                    producer.produce(destinations[m.topic], key=m.key, value=wire, on_delivery=delivered)
                    bump('queued')
                    if topic_metric is not None:
                        topic_metric.labels(topic=destinations[m.topic], outcome='queued').inc()
                    break
                except BufferError:
                    if time.monotonic() >= queue_deadline:
                        raise RuntimeError('Kafka queue remained full')
                    producer.poll(0.1)
            producer.poll(0)
            if counters['queued'] and counters['queued'] % 10000 == 0:
                LOG.info('Replay progress: %s', dict(counters))
    except Exception as exc:
        error = exc
    finally:
        try:
            pending = producer.flush(cfg.replay.producer_flush_timeout_seconds)
        except Exception as exc:
            error = error or exc
        elapsed = time.monotonic() - start
        complete = (error is None and pending == 0 and not counters['failed']
                    and counters['acknowledged'] == counters['queued'] == len(messages))
        status = ('FAILED' if error or pending != 0 or counters['failed']
                  or counters['acknowledged'] != counters['queued'] else
                  'INTERRUPTED' if stop.is_set() else 'PASS' if complete else 'FAILED')
        if active is not None:
            active.set(0)
            duration.set(elapsed)
            status_metric.set({'PASS': 1, 'FAILED': 0, 'INTERRUPTED': -1}[status])
        print(json.dumps(dict(version=VERSION, status=status, replay_run_id=run_id,
                              selected=len(messages), queued=counters['queued'],
                              acknowledged=counters['acknowledged'], failed=counters['failed'],
                              pending=pending, elapsed_seconds=round(elapsed, 3),
                              destinations=destinations, speed=speed), indent=2), flush=True)
    if error is not None:
        raise error
    if pending or counters['failed'] or counters['acknowledged'] != counters['queued']:
        raise RuntimeError('Replay delivery incomplete; do not treat as successful')
    if stop.is_set():
        return 130
    if counters['acknowledged'] != len(messages):
        raise RuntimeError('Replay count mismatch')
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--contract', type=Path)
    parser.add_argument('--dataset-dir', type=Path)
    parser.add_argument('--speed', type=float)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--no-metrics', action='store_true')
    parser.add_argument('--max-events', type=positive_int, help='Limit after time filtering')
    parser.add_argument('--start-time', type=parse_bound, help='Inclusive ISO-8601 bound with timezone')
    parser.add_argument('--end-time', type=parse_bound, help='Exclusive ISO-8601 bound with timezone')
    parser.add_argument('--topic-prefix', help='Route to existing PREFIX-topic names')
    args = parser.parse_args()
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    logging.basicConfig(level=logging.INFO)
    try:
        overrides = {'DATASET_DIR': str(args.dataset_dir.resolve())} if args.dataset_dir else None
        cfg = load_config(overrides=overrides, validate_dataset=True)
        logging.getLogger().setLevel(cfg.logging.level)
        speed = args.speed if args.speed is not None else cfg.replay.speed_multiplier
        if not math.isfinite(speed) or speed <= 0:
            raise ValueError('Speed must be finite and positive')
        path = args.contract or cfg.project.docs_dir / 'dataset_contract.json'
        contract = json.loads(path.read_text(encoding='utf-8-sig'))
        messages, summary = prepare(cfg, contract, stop)
        print(json.dumps(summary, indent=2, ensure_ascii=False), flush=True)
        if stop.is_set():
            return 130
        destinations = destination_topics(cfg, args.topic_prefix)
        messages = select_messages(messages, args.start_time, args.end_time, args.max_events)
        if args.max_events is not None or args.start_time is not None or args.end_time is not None or args.topic_prefix:
            print(json.dumps(dict(status='SELECTION_PASS', selected=len(messages),
                                  by_topic=dict(Counter(destinations[m.topic] for m in messages)),
                                  undated=sum(m.schedule is None for m in messages),
                                  start_time=utc_text(args.start_time), end_time=utc_text(args.end_time),
                                  max_events=args.max_events), indent=2), flush=True)
        if args.dry_run:
            return 0
        return publish(cfg, messages, speed, stop, cfg.metrics.enabled and not args.no_metrics, destinations)
    except InterruptedError:
        return 130
    except Exception:
        LOG.exception('Replay failed')
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
