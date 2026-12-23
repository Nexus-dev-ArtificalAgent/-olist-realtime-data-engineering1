"""Olist read-only dataset audit V1.3.0. Run from the project root.
Exit 0: no failures (warnings possible); 1: audit failures; 2: execution error; 130: interrupted.
Candidate mapping is provisional, not a producer or a data-cleaning policy.
"""
from __future__ import annotations

import argparse
import re
import hashlib
import csv
import json
import sys
import time
import os
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SPECS = {
    'orders': ('order_id customer_id order_status order_purchase_timestamp order_approved_at order_delivered_carrier_date order_delivered_customer_date order_estimated_delivery_date', ('order_id',)),
    'order_items': ('order_id order_item_id product_id seller_id shipping_limit_date price freight_value', ('order_id', 'order_item_id')),
    'order_payments': ('order_id payment_sequential payment_type payment_installments payment_value', ('order_id', 'payment_sequential')),
    'customers': ('customer_id customer_unique_id customer_zip_code_prefix customer_city customer_state', ('customer_id',)),
    'products': ('product_id product_category_name product_name_lenght product_description_lenght product_photos_qty product_weight_g product_length_cm product_height_cm product_width_cm', ('product_id',)),
    'sellers': ('seller_id seller_zip_code_prefix seller_city seller_state', ('seller_id',)),
    'category_translation': ('product_category_name product_category_name_english', ('product_category_name',)),
    'order_reviews': ('review_id order_id review_score review_comment_title review_comment_message review_creation_date review_answer_timestamp', ()),
    'geolocation': ('geolocation_zip_code_prefix geolocation_lat geolocation_lng geolocation_city geolocation_state', ()),
}
OPTIONAL = {'order_reviews', 'geolocation'}
TIMES = ('order_purchase_timestamp', 'order_approved_at', 'order_delivered_carrier_date', 'order_delivered_customer_date', 'order_estimated_delivery_date')
FIXED_PRODUCER_TIME = datetime(2000, 1, 1, tzinfo=timezone.utc)


REFERENCE_FINGERPRINTS = {'orders': {'file': 'olist_orders_dataset.csv', 'sha256': '8df58ef3d2d7e9944010f7beecd9b75367f5588ec6e3c91cec19ae3345ef9ecf', 'bytes': 17654914}, 'order_items': {'file': 'olist_order_items_dataset.csv', 'sha256': '0bc4d068c4fe38cbb01bd90e8746e3c613fe7b4baef75fab7b0e329701c3e279', 'bytes': 15438671}, 'order_payments': {'file': 'olist_order_payments_dataset.csv', 'sha256': '4f713964f2815dbbaa40b9488268c55aac3627bfce5aa96cf58d1f3616de3cc0', 'bytes': 5777138}, 'customers': {'file': 'olist_customers_dataset.csv', 'sha256': '599f71c7d0b5d57d0ef58bf038c7584568c9a25976b54905926f68ef271c19fb', 'bytes': 8562358}, 'products': {'file': 'olist_products_dataset.csv', 'sha256': '3e6569628a17fbc75fd206ee357b59e20364b9afa90f5b6cd5b4d624c58aa9cc', 'bytes': 2379446}, 'sellers': {'file': 'olist_sellers_dataset.csv', 'sha256': '1f643d2b950373b85735e7794b20986f528d7a000432e7c6f9bcbb44d0846a0e', 'bytes': 174703}, 'category_translation': {'file': 'product_category_name_translation.csv', 'sha256': 'a81f0d1f27b27e7293f761bc79e3ce8f348ee39c4b3ed3e49bde38f478586278', 'bytes': 2613}, 'order_reviews': {'file': 'olist_order_reviews_dataset.csv', 'sha256': '012b61c7593e34f51fa614efdf802b9c7056ce6aae5307ddb93236e7cfc797d7', 'bytes': 14451670}, 'geolocation': {'file': 'olist_geolocation_dataset.csv', 'sha256': 'b514f6fc991b9566aeba02aa5d67e2c3630f034b60a0e05aa0d082a3b66d88d6', 'bytes': 61273883}}

class Audit:
    def __init__(self):
        self.mode = "strict"
        self.events = {}
        self.rejections = {}
        self.policy_result = {}
        self.checks = []
        self.exceptions = []
        self.fingerprints = {}
        self.baseline = {}
        self.run_id = os.urandom(16).hex()
        self.started = time.monotonic()
        self.stage = 'initialization'
        self.progress = {}
        self.timings = {}
        self.stage_started = self.started

    def exception(self, kind, **details):
        self.exceptions.append(dict(kind=kind, **details))

    def begin(self, stage):
        now = time.monotonic()
        self.timings[self.stage] = round(now - self.stage_started, 3)
        self.stage, self.stage_started = stage, now
        self.progress = {}
        print(f'[{stage}] Starting...', flush=True)

    def update(self, done, total=None, **details):
        elapsed = time.monotonic() - self.stage_started
        rate = done / elapsed if elapsed else 0
        self.progress = dict(processed=done, total=total, elapsed_seconds=round(elapsed, 2),
                             rows_per_second=round(rate, 2), **details)
        if total is not None and rate:
            self.progress['eta_seconds'] = round(max(0, total-done)/rate, 2)
        pct = f' ({100*done/total:.1f}%)' if total else ''
        eta = self.progress.get('eta_seconds')
        print(f'[{self.stage}] {done:,}' + (f'/{total:,}' if total is not None else '')
              + pct + f' | {elapsed:.1f}s | {rate:.1f} rows/s'
              + (f' | ETA {eta:.1f}s' if eta is not None else '')
              + (f' | {details}' if details else ''), flush=True)


    def add(self, group, name, status, **details):
        self.checks.append(dict(group=group, name=name, status=status, **details))

    def count(self, group, name, count, *, severity='FAIL', **details):
        self.add(group, name, severity if count else 'PASS', count=count, **details)


def timestamp(value, zone, *, policy=False):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError('INVALID_FORMAT') from exc
    if dt.tzinfo is not None:
        raise ValueError('expected naive source timestamp')
    candidates = {dt.replace(tzinfo=zone, fold=f).astimezone(timezone.utc) for f in (0, 1)}
    valid = {x for x in candidates if x.astimezone(zone).replace(tzinfo=None) == dt}
    if len(valid) == 2 and policy:
        return dt.replace(tzinfo=zone, fold=0).astimezone(timezone.utc)
    if len(valid) != 1:
        raise ValueError('DST_AMBIGUOUS' if valid else 'DST_NONEXISTENT')
    return valid.pop()


def read_tables(cfg, audit):
    tables = {}
    for name, (columns, keys) in SPECS.items():
        audit.begin(f"DA-01/04/06 load {name}")
        path = getattr(cfg.dataset, name + '_path')
        required = name not in OPTIONAL
        severity = 'FAIL' if required else 'WARNING'
        try:
            before = path.stat()
            digest = hashlib.sha256()
            with path.open('rb') as raw:
                for chunk in iter(lambda: raw.read(1024 * 1024), b''):
                    digest.update(chunk)
            audit.fingerprints[name] = dict(file=path.name, sha256=digest.hexdigest(), bytes=before.st_size)
            with path.open('r', encoding='utf-8-sig', newline='') as f:
                reader = csv.DictReader(f, strict=True)
                header = reader.fieldnames or []
                missing = sorted(set(columns.split()) - set(header))
                extra = sorted(set(header) - set(columns.split()))
                audit.add('DA-02', name, severity if missing or len(header) != len(set(header)) else 'PASS', columns=header, missing=missing, extra=extra)
                if missing or len(header) != len(set(header)):
                    continue
                rows, nulls, distinct, key_counts = [], Counter(), defaultdict(set), Counter()
                malformed = null_keys = n = 0
                for row in reader:
                    n += 1
                    if n % 25000 == 0:
                        audit.update(n)
                    if None in row or any(v is None for v in row.values()):
                        malformed += 1
                        continue
                    for col, value in row.items():
                        if not value.strip():
                            nulls[col] += 1
                        if col in keys or col in ('order_status', 'customer_state', 'payment_type', 'customer_unique_id', 'product_category_name', 'order_id', 'review_id', 'geolocation_zip_code_prefix'):
                            distinct[col].add(value)
                    if keys:
                        key = tuple(row[k] for k in keys)
                        null_keys += int(any(not v.strip() for v in key))
                        key_counts[key] += 1
                    if name not in OPTIONAL or name == 'order_reviews':
                        rows.append(row if name != 'order_reviews' else {'order_id': row['order_id']})
                after = path.stat()
                if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                    raise RuntimeError(f"Source changed during audit: {path}")
                audit.update(n)
                audit.add('DA-01', name, severity if malformed or not n else 'PASS', bytes=path.stat().st_size, encoding='UTF-8 (BOM accepted)', malformed_rows=malformed)
                audit.add('DA-03', name, 'PASS', rows=n, cardinality={k: len(v - {''}) for k, v in distinct.items()})
                audit.add('DA-06', name, 'WARNING' if nulls else 'PASS', missing={k: {'count': nulls[k], 'rate': nulls[k]/n if n else 0} for k in header})
                if keys:
                    audit.count('DA-04', name, null_keys + sum(v-1 for v in key_counts.values()), null_keys=null_keys, duplicate_excess=sum(v-1 for v in key_counts.values()))
                else:
                    audit.add('DA-04', name, 'SKIPPED', reason='No uniqueness assumption for this source')
                if not malformed and n:
                    tables[name] = rows
        except (OSError, UnicodeError, csv.Error) as exc:
            audit.add('DA-01', name, severity, error=str(exc))
    return tables


def analyze(t, cfg, audit, es):
    needed = set(SPECS) - OPTIONAL
    if not needed <= t.keys():
        for group in ('DA-05','DA-07','DA-08','DA-09','DA-10','DA-11','DA-12'):
            audit.add(group, 'dependent checks', 'SKIPPED', reason='Required tables unavailable')
        return
    audit.begin("DA-05 relationships")
    normalized = {}
    groups = defaultdict(set)
    for row in t['customers']:
        raw = row['customer_unique_id']
        clean = raw[1:-1] if re.fullmatch(r'"[a-f0-9]{32}"', raw) else raw
        groups[clean].add(raw)
        normalized[row['customer_id']] = clean
    collisions = {k: sorted(v) for k,v in groups.items() if len(v)>1}
    if audit.mode == 'policy':
        audit.count('PV','identifier collisions',len(collisions), collisions=collisions)
        for row in t['customers']:
            raw = row['customer_unique_id']
            clean = normalized[row['customer_id']]
            if raw != clean and clean not in collisions:
                audit.exception('policy_normalization', policy_id='DEP-01', customer_id=row['customer_id'], original=raw, normalized=clean)
            elif clean in collisions:
                normalized[row['customer_id']] = raw
    def parse_time(value, table, field, oid):
        try:
            return timestamp(value, zone)
        except ValueError as exc:
            if audit.mode != 'policy' or str(exc) != 'DST_AMBIGUOUS':
                raise
            resolved = timestamp(value, zone, policy=True)
            audit.exception('policy_timestamp', policy_id='DEP-02', table=table, field=field, order_id=oid, original=value, resolved_utc=resolved.isoformat(), fold=0)
            return resolved

    indexes = {name: {r[key]: r for r in t[name]} for name, key in [('orders','order_id'),('customers','customer_id'),('products','product_id'),('sellers','seller_id'),('category_translation','product_category_name')]}
    for child, col, parent in [('orders','customer_id','customers'),('order_items','order_id','orders'),('order_items','product_id','products'),('order_items','seller_id','sellers'),('order_payments','order_id','orders'),('products','product_category_name','category_translation'),('order_reviews','order_id','orders')]:
        if child not in t:
            continue
        optional = child in OPTIONAL or child == 'products'
        missing = 0
        for r in t[child]:
            if (r[col] or not optional) and r[col] not in indexes[parent]:
                missing += 1
                audit.exception('orphan_reference', table=child, field=col, value=r[col], parent=parent, order_id=r.get('order_id'), record=r)
        audit.count('DA-05', f'{child}.{col} -> {parent}', missing, severity='WARNING' if optional else 'FAIL')
    audit.begin("DA-08 monetary validation")
    items, payments = defaultdict(list), defaultdict(list)
    money_totals = defaultdict(Decimal)
    per_order = defaultdict(lambda: defaultdict(Decimal))
    for name, cols, dest in [('order_items', ('price','freight_value'), items), ('order_payments', ('payment_value',), payments)]:
        audit.begin(f"DA-08 {name}")
        invalid = Counter()
        for i, r in enumerate(t[name], 1):
            if i % 25000 == 0:
                audit.update(i, len(t[name]), table=name)
            dest[r['order_id']].append(r)
            for col in cols:
                try:
                    value = Decimal(es.normalize_money(r[col], field_name=col))
                    money_totals[col] += value
                    per_order[r['order_id']][col] += value
                except (ValueError, InvalidOperation):
                    invalid[col] += 1
        audit.count('DA-08', name, sum(invalid.values()), invalid=dict(invalid))
    for oid, v in per_order.items():
        delta = v['price'] + v['freight_value'] - v['payment_value']
        if delta:
            audit.exception('financial_discrepancy', order_id=oid, gmv=str(v['price']), freight=str(v['freight_value']), payment=str(v['payment_value']), difference=str(delta))
    differences = [v['price'] + v['freight_value'] - v['payment_value'] for v in per_order.values()]
    audit.count('DA-08', 'order value vs payment total', sum(x != 0 for x in differences), severity='WARNING', totals={k:str(v) for k,v in money_totals.items()}, net_difference=str(sum(differences, Decimal(0))))
    zone = ZoneInfo(cfg.replay.source_timezone)
    bad_times, chronology, statuses, lifecycle = Counter(), Counter(), Counter(), Counter()
    eligible, accepted, rejected, absent = Counter(), Counter(), Counter(), Counter()
    errors = defaultdict(Counter)
    seen = set()
    duplicate_ids = 0
    first = last = None
    max_bytes = 0

    replay_money = defaultdict(Decimal)
    anomaly_orders = set()
    affected_orders = set()
    def candidate(kind, dt, payload_factory, source=None):
        nonlocal first, last, max_bytes, duplicate_ids
        eligible[kind] += 1
        key = (kind, oid, source["payment_sequential"] if kind == "payment.recorded" else "")
        try:
            if dt is None:
                raise ValueError('invalid source timestamp')
            payload = payload_factory()
            event = es.create_event(event_type=kind, event_time=dt, payload=payload, producer_time=FIXED_PRODUCER_TIME)
            wire = event.to_bytes()
            es.validate_kafka_message(topic=event.kafka_topic, key=event.kafka_key_bytes(), value=wire)
            if event.event_id in seen:
                duplicate_ids += 1
            seen.add(event.event_id)
            audit.events[key] = (event.event_id, hashlib.sha256(es.canonical_business_content(event).encode("utf-8")).hexdigest())
            accepted[kind] += 1
            if kind == "order.created":
                replay_money["gmv"] += sum((Decimal(x["price"]) for x in payload["items"]), Decimal(0))
                replay_money["freight"] += sum((Decimal(x["freight_value"]) for x in payload["items"]), Decimal(0))
            elif kind == "payment.recorded":
                replay_money["payment"] += Decimal(payload["payment_value"])
            max_bytes = max(max_bytes, len(wire))
            first = dt if first is None else min(first, dt)
            last = dt if last is None else max(last, dt)
        except (ValueError, KeyError, TypeError, InvalidOperation) as exc:
            rejected[kind] += 1
            audit.rejections[key] = str(exc)
            affected_orders.add(oid)
            audit.exception("rejected_event", order_id=oid, event_type=kind, error_type=type(exc).__name__, error=str(exc), source=source or order, customer=indexes["customers"].get(order["customer_id"]))
            errors[kind][type(exc).__name__ + ': ' + str(exc)[:180]] += 1

    audit.begin('DA-07/09/10/11 order and event validation')
    total_orders = len(t['orders'])
    for i, order in enumerate(t['orders'], 1):
        oid = order['order_id']
        status = order['order_status']
        statuses[status] += 1
        dates = {}
        for col in TIMES:
            try:
                dates[col] = parse_time(order[col], "orders", col, oid)
            except ValueError as exc:
                bad_times[col] += 1
                audit.exception("invalid_timestamp", order_id=oid, table="orders", field=col, value=order[col], reason=str(exc))
                dates[col] = None
        for pair_index, a in enumerate(TIMES[:4]):
            for b in TIMES[pair_index+1:4]:
                if dates[a] and dates[b] and dates[b] < dates[a]:
                    chronology[a + ' > ' + b] += 1
                    anomaly_orders.add(oid)
                    audit.exception('chronological_anomaly', order_id=oid, earlier_field=a, later_field=b, earlier_value=order[a], later_value=order[b])
        if status == 'delivered' and not order[TIMES[3]]:
            lifecycle['delivered without completion timestamp'] += 1
        if status != 'delivered' and order[TIMES[3]]:
            lifecycle['non-delivered with completion timestamp'] += 1
        identity = {'order_id':oid, 'customer_id':order['customer_id']}
        def estimate():
            if order[TIMES[4]] and dates[TIMES[4]] is None:
                raise ValueError('invalid estimated delivery timestamp')
            return dates[TIMES[4]]
        def created():
            customer = indexes['customers'][order['customer_id']]
            return dict(identity, customer_unique_id=normalized[order['customer_id']] if audit.mode == 'policy' else customer['customer_unique_id'], customer_city=customer['customer_city'], customer_state=customer['customer_state'], estimated_delivery_date=estimate(), items=[dict(order_item_id=int(r['order_item_id']), product_id=r['product_id'], seller_id=r['seller_id'], product_category_name=indexes['products'][r['product_id']]['product_category_name'] or None, price=r['price'], freight_value=r['freight_value']) for r in items[oid]])
        candidate('order.created', dates[TIMES[0]], created)
        for kind, col in [('order.approved',TIMES[1]),('delivery.dispatched',TIMES[2]),('delivery.completed',TIMES[3])]:
            if order[col]:
                candidate(kind, dates[col], lambda: dict(identity, estimated_delivery_date=estimate()) if kind == 'delivery.completed' else identity)
            else:
                absent[kind] += 1
        for p in payments[oid]:
            if not order[TIMES[1]]:
                absent['payment.recorded'] += 1
                affected_orders.add(oid)
                audit.exception('payment_missing_approval', order_id=oid, source=p)
                continue
            candidate('payment.recorded', dates[TIMES[1]], lambda: dict(identity, payment_sequential=int(p['payment_sequential']), payment_type=p['payment_type'], payment_installments=int(p['payment_installments']), payment_value=p['payment_value'], timestamp_source='order_approved_at', timestamp_is_proxy=True), source=p)
        if i % 1000 == 0 or i == total_orders:
            audit.update(i, total_orders, candidates=sum(eligible.values()), accepted=sum(accepted.values()), rejected=sum(rejected.values()))
    audit.begin('DA-07 shipping timestamps')
    for table, cols in [('order_items',('shipping_limit_date',))]:
        for i, r in enumerate(t[table], 1):
            if i % 25000 == 0 or i == len(t[table]):
                audit.update(i, len(t[table]))
            for col in cols:
                try:
                    if not parse_time(r[col], table, col, r["order_id"]):
                        raise ValueError("MISSING_TIMESTAMP")
                except ValueError as exc:
                    bad_times[col] += 1
                    audit.exception("invalid_timestamp", table=table, order_id=r["order_id"], order_item_id=r["order_item_id"], field=col, value=r[col], reason=str(exc))
    audit.baseline = {
        'scope': 'accepted candidate events; not published or deduplicated',
        'raw': {k: str(money_totals[v]) for k,v in [('gmv','price'),('freight','freight_value'),('payment','payment_value')]},
        'accepted': {k: str(replay_money[k]) for k in ('gmv','freight','payment')},
        'excluded_difference': {k: str(money_totals[v]-replay_money[k]) for k,v in [('gmv','price'),('freight','freight_value'),('payment','payment_value')]},
        'distinct_affected_orders': len(affected_orders), 'distinct_chronology_orders': len(anomaly_orders),
        'duplicate_event_ids': duplicate_ids, 'valid_for_reconciliation': not duplicate_ids and not any(c['status']=='FAIL' for c in audit.checks if c['group'] in ('DA-04','DA-08'))}
    for oid in sorted(affected_orders):
        v = per_order[oid]
        audit.exception('affected_order_financials', order_id=oid, gmv=str(v['price']), freight=str(v['freight_value']), payment=str(v['payment_value']), order=indexes['orders'].get(oid))
    audit.count('DA-07','invalid or ambiguous timestamps',sum(bad_times.values()), by_field=dict(bad_times), timezone=str(zone))
    audit.count('DA-07','chronological anomalies',sum(chronology.values()),severity='WARNING',by_pair=dict(chronology))
    audit.add('DA-09','order status distribution','WARNING' if lifecycle else 'PASS', distribution=dict(statuses), anomalies=dict(lifecycle))
    audit.add('DA-10','candidate eligibility','WARNING' if absent['payment.recorded'] else 'PASS', candidates=dict(eligible), missing_timestamp=dict(absent), orphan_payment_rows=sum(len(v) for k,v in payments.items() if k not in indexes['orders']), orphan_item_rows=sum(len(v) for k,v in items.items() if k not in indexes['orders']), policy='Payment approval proxy; missing approval is reported, not fabricated; category uses source Portuguese name')
    audit.count('DA-11','event contract rejections',sum(rejected.values()), accepted=dict(accepted), rejected=dict(rejected), top_errors={k:v.most_common(15) for k,v in errors.items()}, schema_version=es.SCHEMA_VERSION)
    audit.count('DA-11','duplicate candidate event IDs',duplicate_ids)
    span=(last-first).total_seconds() if first and last else None
    audit.add('DA-12','replay estimate','PASS' if first else 'FAIL', accepted_events=sum(accepted.values()), first_utc=first.isoformat() if first else None,last_utc=last.isoformat() if last else None, source_span_seconds=span, speed_multiplier=cfg.replay.speed_multiplier, ideal_replay_seconds=span/cfg.replay.speed_multiplier if span is not None else None, max_event_bytes=max_bytes, note='Ideal clock only; excludes Kafka overhead and sleep-cap policy. No Kafka publication tested.')


def write_report(directory, audit, dataset, outcome, error=None):
    counts = Counter(c['status'] for c in audit.checks)
    status = outcome or ('FAIL' if counts['FAIL'] else 'WARNING' if counts['WARNING'] or counts['SKIPPED'] else 'PASS')
    timings = dict(audit.timings)
    timings[audit.stage] = round(time.monotonic() - audit.stage_started, 3)
    report = dict(version='1.3.0', generated_at=datetime.now(timezone.utc).isoformat(),
                  dataset=str(dataset), summary=dict(counts), status=status,
                  complete=outcome is None, checks=audit.checks,
                  elapsed_seconds=round(time.monotonic()-audit.started, 3),
                  stage=audit.stage, last_progress=audit.progress, stage_seconds=timings)
    if audit.policy_result:
        report.update({k:v for k,v in audit.policy_result.items() if k in ('raw_dataset_quality','policy_validation','dataset_readiness')})
    if error:
        report['error'] = error
    report.update(mode=audit.mode, policy_result=audit.policy_result, run_id=audit.run_id, fingerprints=audit.fingerprints, replay_baseline=audit.baseline, exception_counts=dict(Counter(x['kind'] for x in audit.exceptions)))
    directory.mkdir(parents=True, exist_ok=True)
    exception_stem = 'dataset_audit_exceptions' + ('_partial' if outcome else '')
    exception_report = dict(version='1.3.0', run_id=audit.run_id, complete=outcome is None, status=status, exceptions=audit.exceptions)
    target = directory / (exception_stem + '.json')
    temp = target.with_suffix('.json.tmp')
    temp.write_text(json.dumps(exception_report, ensure_ascii=False, indent=2), encoding='utf-8')
    os.replace(temp, target)
    target = directory / (exception_stem + '.csv')
    temp = target.with_suffix('.csv.tmp')
    with temp.open('w', encoding='utf-8-sig', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=['run_id','kind','order_id','event_type','field','details_json'])
        writer.writeheader()
        for x in audit.exceptions:
            row = {k: x.get(k, '') for k in ('kind','order_id','event_type','field')}
            row = {k: ("'" + v if isinstance(v,str) and v.startswith(('=', '+', '-', '@', '\t', '\r')) else v) for k,v in row.items()}
            writer.writerow(dict(row, run_id=audit.run_id, details_json=json.dumps(x, ensure_ascii=False)))
    os.replace(temp, target)
    stem = 'dataset_audit_report' if outcome is None else 'dataset_audit_report_partial'
    lines = [f"Dataset audit: {status}", json.dumps(report['summary']),
             f"Complete: {report['complete']} | Elapsed: {report['elapsed_seconds']}s",
             f"Stage: {audit.stage} | Last progress: {audit.progress}"]
    if error:
        lines.append(error)
    lines.append('Policy result: ' + json.dumps(audit.policy_result))
    lines.append('Replay baseline: ' + json.dumps(audit.baseline))
    lines.append('Exception counts: ' + json.dumps(report['exception_counts']))
    lines += [f"[{c['status']}] {c['group']} {c['name']}\n  " + json.dumps({k:v for k,v in c.items() if k not in ('status','group','name')},ensure_ascii=False) for c in audit.checks]
    for ext, content in [('json', json.dumps(report, ensure_ascii=False, indent=2)), ('txt', '\n'.join(lines)+'\n')]:
        target = directory / f'{stem}.{ext}'
        temp = target.with_suffix(target.suffix + '.tmp')
        temp.write_text(content, encoding='utf-8')
        os.replace(temp, target)
    print('\n'.join(lines[:4]), flush=True)
    print('Reports:', directory / stem, flush=True)
    return 1 if counts['FAIL'] else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=('strict','policy','compare'), default='strict')
    parser.add_argument('--dataset-dir', type=Path)
    parser.add_argument('--report-dir', type=Path, default=ROOT/'docs')
    args = parser.parse_args()
    audit = Audit()
    dataset = args.dataset_dir or ROOT/'data'/'raw'
    print('OLIST DATASET AUDIT V1.3.0', flush=True)
    try:
        from src.common.config import load_config
        from src.common import event_schema as es
        cfg = load_config(overrides={'DATASET_DIR':str(args.dataset_dir.resolve())} if args.dataset_dir else None)
        dataset = cfg.dataset.directory
        ZoneInfo(cfg.replay.source_timezone)
        tables = read_tables(cfg, audit)
        analyze(tables, cfg, audit, es)
        strict = audit
        fingerprint_ok = strict.fingerprints == REFERENCE_FINGERPRINTS
        strict.policy_result = dict(raw_dataset_quality='FAIL' if any(c['status']=='FAIL' for c in strict.checks) else 'WARNING' if any(c['status']=='WARNING' for c in strict.checks) else 'PASS', policy_validation='NOT_EVALUATED', dataset_readiness='NOT_EVALUATED', reference_fingerprint_match=fingerprint_ok)
        if args.mode == 'strict':
            return write_report(args.report_dir, strict, dataset, None)
        audit = Audit()
        audit.mode = 'policy'
        audit.run_id = strict.run_id
        audit.fingerprints = strict.fingerprints.copy()
        audit.checks = [c.copy() for c in strict.checks if c['group'] in ('DA-01','DA-02','DA-03','DA-04','DA-06')]
        analyze(tables, cfg, audit, es)
        recovered = set(audit.events) - set(strict.events)
        lost = set(strict.events) - set(audit.events)
        changed = {k for k in set(strict.events)&set(audit.events) if strict.events[k]!=audit.events[k]}
        allowed_orphan = ('order.created','21533e635256523fb56f1ce0d97439b9','')
        unexpected = set(audit.rejections) - {allowed_orphan}
        # Exact reference snapshot is required; no blanket waiver of other failures.
        failures = [c for c in audit.checks if c['status']=='FAIL' and not (
            (c['group']=='DA-05' and c['name']=='orders.customer_id -> customers' and c.get('count')==1)
            or (c['group']=='DA-11' and c['name']=='event contract rejections' and c.get('count')==1))]
        missing_payments = sum(x['kind']=='payment_missing_approval' for x in audit.exceptions)
        orphan_records = [x for x in audit.exceptions if x['kind']=='orphan_reference' and x.get('table')=='orders']
        expected_orphan = len(orphan_records)==1 and orphan_records[0].get('order_id')==allowed_orphan[1] and orphan_records[0].get('value')=='89bd3cf6475e5036e8e417aa3851e548'
        unchanged = True
        for name, fp in strict.fingerprints.items():
            digest = hashlib.sha256()
            with getattr(cfg.dataset, name+'_path').open('rb') as f:
                for chunk in iter(lambda: f.read(1024*1024), b''):
                    digest.update(chunk)
            unchanged &= digest.hexdigest()==fp['sha256']
        criteria = dict(fingerprint=fingerprint_ok and unchanged, strict_counts=len(strict.events)==496530 and len(strict.rejections)==37, recovered=len(recovered)==36, accepted=len(audit.events)==496566, quarantine=set(audit.rejections)=={allowed_orphan} and expected_orphan, unexpected_rejections=not unexpected, no_lost_or_changed=not lost and not changed, no_other_failures=not failures, missing_approval=missing_payments==175, payment_baseline=Decimal(audit.baseline.get('accepted',{}).get('payment','0'))==Decimal('15971742.35'), duplicate_ids=strict.baseline.get('duplicate_event_ids')==0 and audit.baseline.get('duplicate_event_ids')==0)
        for k in sorted(recovered):
            audit.exception('recovered_event', event_type=k[0], order_id=k[1], payment_sequential=k[2], event_id=audit.events[k][0], strict_error=strict.rejections.get(k))
        for k in sorted(audit.rejections):
            audit.exception('quarantined_event', event_type=k[0], order_id=k[1], payment_sequential=k[2], reason=audit.rejections[k], approved=k==allowed_orphan and expected_orphan)
        passed = all(criteria.values())
        audit.policy_result = dict(policy_version='1.0.0', raw_dataset_quality=strict.policy_result['raw_dataset_quality'], policy_validation='PASS' if passed else 'FAIL', dataset_readiness='READY_WITH_EXCEPTIONS' if passed else 'NOT_READY', criteria=criteria, strict_baseline=strict.baseline, policy_baseline=audit.baseline, recovered_events=len(recovered), lost_events=len(lost), changed_events=len(changed), unexpected_rejections=len(unexpected), quarantined_candidates=len(audit.rejections), missing_approval_payments=missing_payments, strict_checks=strict.checks)
        if args.mode == 'compare':
            write_report(args.report_dir/'strict', strict, dataset, None)
        write_report(args.report_dir, audit, dataset, None)
        return 0 if passed else 1
    except KeyboardInterrupt:
        outcome, error, code = 'INTERRUPTED', 'Audit interrupted; checks are incomplete.', 130
    except Exception as exc:
        outcome, error, code = 'ERROR', f'Audit execution error: {type(exc).__name__}: {exc}', 2
    print(error, file=sys.stderr, flush=True)
    try:
        write_report(args.report_dir, audit, dataset, outcome, error)
    except (Exception, KeyboardInterrupt) as exc:
        print(f'Partial report could not be saved: {exc}', file=sys.stderr)
    return code


if __name__ == '__main__':
    sys.exit(main())
