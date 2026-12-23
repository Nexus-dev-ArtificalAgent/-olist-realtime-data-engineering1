"""Olist Unified Serving V1.0.1: offline, read-only KPI snapshot.
Pause producer, drain consumers, stop writers and finish ETL before running.
Batch is authoritative only for verified matching minute windows; Speed supplies
provisional windows. Never sum overlapping sources. No automatic publication.
"""
from __future__ import annotations
import argparse
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import sys

from src.common.config import get_config
from src.serving.reconciliation import COUNTS, METRICS, cents, minute_bound, event_bound

VERSION = '1.0.1'
ZERO = (0,) * len(METRICS)


def epoch_minute(value):
    dt = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace('Z', '+00:00'))
    if dt.tzinfo is None:
        raise ValueError('Timezone missing in event timestamp')
    return int(dt.timestamp() // 60) * 60


def index(rows):
    events, windows = {}, defaultdict(set)
    for eid, digest, kind, timestamp in rows:
        eid = str(eid)
        if eid in events:
            raise ValueError(f'Duplicate event ID: {eid}')
        digest = digest.decode('ascii') if isinstance(digest, bytes) else str(digest)
        w = epoch_minute(timestamp)
        events[eid] = (digest, str(kind), w)
        windows[w].add(eid)
    return events, windows


def unify(speed_events, batch_events, speed_metrics, batch_metrics):
    a, aw = index(speed_events)
    b, bw = index(batch_events)
    if b.keys() - a.keys():
        raise ValueError('Batch-only events: Speed coverage incomplete; reconcile first')
    if any(a[k] != v for k, v in b.items()):
        raise ValueError('Shared event content or window mismatch; reconcile first')
    if not a:
        raise ValueError('No events to serve')
    x, y = dict(speed_metrics), dict(batch_metrics)
    if len(x) != len(speed_metrics) or len(y) != len(batch_metrics):
        raise ValueError('Duplicate metric windows')
    if set(x) - set(aw) or set(y) - set(bw):
        raise ValueError('Metric window without corresponding events')
    rows = []
    for w in sorted(set(aw) | set(bw) | set(x) | set(y)):
        sv, bv = x.get(w, ZERO), y.get(w, ZERO)
        if len(sv) != len(METRICS) or len(bv) != len(METRICS):
            raise ValueError('Invalid KPI vector')
        same = aw[w] == bw[w] and sv == bv and w in x and w in y
        if aw[w] == bw[w] and sv != bv and a.keys() == b.keys():
            raise ValueError(f'KPI mismatch with identical event coverage: {event_bound(w)}')
        if w not in x:
            raise ValueError(f'Missing Speed metric window: {event_bound(w)}')
        rows.append({'window_epoch': w, 'window_utc': event_bound(w),
                     'source': 'batch' if same else 'speed',
                     'quality': 'matched' if same else 'provisional',
                     **dict(zip(METRICS, bv if same else sv))})
    return rows


def read_sources(cfg):
    import clickhouse_connect
    cols = 'event_id, business_content_hash, event_type, event_time'
    with closing(sqlite3.connect(**cfg.require_sqlite().connection_options(read_only=True))) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        if db.execute('PRAGMA user_version').fetchone()[0] != 10100:
            raise ValueError('Expected SQLite schema 1.1.0')
        if db.execute("SELECT count(*) FROM event_conflicts WHERE resolution_status='unresolved'").fetchone()[0]:
            raise ValueError('Unresolved Speed conflicts')
        a = db.execute('SELECT '+cols+' FROM processed_events').fetchall()
        x = [(int(r[0]), tuple(map(int,r[1:]))) for r in db.execute('SELECT window_start, '+', '.join(METRICS)+' FROM metrics_1m')]
        ch = clickhouse_connect.get_client(**cfg.require_clickhouse().client_options(), settings={'readonly':1})
        try:
            latest = ch.query('SELECT status FROM batch_runs FINAL ORDER BY started_at DESC LIMIT 1').result_rows
            if not latest or latest[0][0] != 'completed':
                raise ValueError('Latest Batch run is not completed')
            for sql in ('SELECT count(*) FROM v_conflicting_events', "SELECT count(*) FROM event_conflicts FINAL WHERE resolution_status='unresolved'"):
                if ch.query(sql).result_rows[0][0]:
                    raise ValueError('Unresolved Batch conflicts')
            b = ch.query('SELECT event_id, business_content_hash, event_type, '
                         "formatDateTime(event_time, '%Y-%m-%dT%H:%i:%S', 'UTC') AS event_time_utc "
                         'FROM v_canonical_events').result_rows
            # ClickHouse formats explicitly in UTC; append the UTC designator.
            b = [(eid, digest, kind, timestamp + 'Z') for eid, digest, kind, timestamp in b]
            y = [(int(r[0]),tuple(map(int,r[1:9]))+tuple(map(cents,r[9:]))) for r in ch.query('SELECT window_start_epoch, '+', '.join(COUNTS)+', gmv, freight_value, payment_total FROM v_metrics_1m').result_rows]
        finally:
            ch.close()
    return a,b,x,y


def summarize(rows):
    totals = {k:sum(r[k] for r in rows) for k in METRICS}
    orders = totals['order_created_count']
    estimated = totals['delivery_with_estimate_count']
    return {**totals, 'aov_brl': str((Decimal(totals['gmv_cents'])/100/orders).quantize(Decimal('.01'))) if orders else None,
            'late_delivery_rate': str((Decimal(totals['late_delivery_count'])/estimated).quantize(Decimal('.000001'))) if estimated else None}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--start'); p.add_argument('--end')
    p.add_argument('--json', type=Path, help='Create new JSON snapshot (never overwrite)')
    p.add_argument('--include-windows', action='store_true')
    args = p.parse_args()
    try:
        if bool(args.start) != bool(args.end):
            raise ValueError('Supply both time bounds or neither')
        start,end = (minute_bound(args.start),minute_bound(args.end)) if args.start else (None,None)
        if start is not None and start >= end:
            raise ValueError('Start must precede end')
        a,b,x,y = read_sources(get_config(require_sqlite=True,require_clickhouse=True))
        rows = unify(a,b,x,y)
        if start is not None:
            rows = [r for r in rows if start <= r['window_epoch'] < end]
        if not rows:
            raise ValueError('No windows in requested scope')
        provisional = sum(r['source']=='speed' for r in rows)
        result = {'version':VERSION,'status':'PROVISIONAL' if provisional else 'MATCHED',
                  'generated_at_utc':datetime.now(timezone.utc).isoformat(),
                  'scope':{'start_utc':args.start,'end_utc_exclusive':args.end},
                  'global_speed_events':len(a),'global_batch_events':len(b),
                  'batch_windows':len(rows)-provisional,'speed_windows':provisional,
                  'totals':summarize(rows)}
        if args.include_windows or args.json:
            result['windows'] = rows
        if args.json:
            with args.json.open('x',encoding='utf-8') as f:
                json.dump(result,f,indent=2); f.write('\n')
        if not args.include_windows:
            result.pop('windows',None)
        print(json.dumps(result,indent=2))
        return 0
    except Exception as exc:
        print(f'Serving failed: {type(exc).__name__}: {exc}',file=sys.stderr)
        return 1

if __name__ == '__main__':
    raise SystemExit(main())
