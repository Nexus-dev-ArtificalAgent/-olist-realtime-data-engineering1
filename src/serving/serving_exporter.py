"""Olist Serving Exporter V1.0.0. Publish verified offline JSON snapshots.
Run unified_serving with --json while writers are stopped; publish atomically.
Prometheus scrape time is not business event time.
"""
from __future__ import annotations
import argparse
from datetime import datetime, timezone
import json
import logging
import math
from pathlib import Path
import signal
import threading
import time

from prometheus_client import CollectorRegistry, start_http_server
from prometheus_client.core import GaugeMetricFamily, CounterMetricFamily
from src.common.config import get_config
from src.serving.reconciliation import METRICS, MONEY

VERSION = '1.0.0'
LOG = logging.getLogger('olist.serving.exporter')


def load_snapshot(path):
    with path.open(encoding='utf-8-sig') as f:
        data = json.load(f)
    if data['version'] != '1.0.1' or data['status'] not in ('MATCHED', 'PROVISIONAL'):
        raise ValueError('Unsupported snapshot version or status')
    if data['scope'] != {'start_utc': None, 'end_utc_exclusive': None}:
        raise ValueError('Only full-scope snapshots are supported')
    dt = datetime.fromisoformat(data['generated_at_utc'].replace('Z', '+00:00'))
    if dt.tzinfo is None or dt.timestamp() > time.time() + 5:
        raise ValueError('Invalid snapshot timestamp')
    values = {}
    for key in (*METRICS, 'global_speed_events', 'global_batch_events', 'batch_windows', 'speed_windows'):
        value = data['totals'][key] if key in METRICS else data[key]
        if type(value) is not int or value < 0:
            raise ValueError(f'Invalid count or amount: {key}')
        values[key] = value
    if not values['batch_windows'] + values['speed_windows']:
        raise ValueError('Empty snapshot')
    if (data['status'] == 'PROVISIONAL') != bool(values['speed_windows']):
        raise ValueError('Inconsistent snapshot status')
    if values['global_batch_events'] > values['global_speed_events']:
        raise ValueError('Invalid event coverage')
    for key in ('aov_brl', 'late_delivery_rate'):
        raw = data['totals'][key]
        value = math.nan if raw is None else float(raw)
        if raw is not None and (not math.isfinite(value) or value < 0 or (key == 'late_delivery_rate' and value > 1)):
            raise ValueError(f'Invalid {key}')
        values[key] = value
    return dt.timestamp(), data['status'], values


class Exporter:
    def __init__(self, path, max_age):
        self.path, self.max_age = path, max_age
        self.lock = threading.Lock()
        self.snapshot = None
        self.ok = False
        self.errors = 0
        self.duration = 0.0

    def refresh(self):
        start = time.monotonic()
        try:
            candidate = load_snapshot(self.path)
            with self.lock:
                if self.snapshot and candidate[0] < self.snapshot[0]:
                    raise ValueError('Snapshot timestamp moved backwards')
                changed = candidate != self.snapshot
                self.snapshot, self.ok = candidate, True
            if changed:
                LOG.info('Snapshot loaded: status=%s batch_windows=%s speed_windows=%s', candidate[1], candidate[2]['batch_windows'], candidate[2]['speed_windows'])
        except Exception as exc:
            with self.lock:
                self.ok = False
                self.errors += 1
            LOG.warning('Snapshot refresh failed: %s: %s', type(exc).__name__, exc)
        finally:
            with self.lock:
                self.duration = time.monotonic() - start

    def collect(self):
        with self.lock:
            snap, ok, errors, duration = self.snapshot, self.ok, self.errors, self.duration
        def gauge(name, help_text, value):
            return GaugeMetricFamily('olist_serving_' + name, help_text, value=value)
        age = max(0, time.time() - snap[0]) if snap else math.nan
        yield gauge('snapshot_available', 'A valid snapshot has been loaded', int(snap is not None))
        yield gauge('refresh_success', 'Most recent snapshot read succeeded', int(ok))
        yield gauge('snapshot_stale', 'Snapshot missing, expired or refresh failed', int(not snap or not ok or age > self.max_age))
        yield gauge('snapshot_age_seconds', 'Age since snapshot generation, not event freshness', age)
        yield gauge('snapshot_timestamp_seconds', 'Snapshot generation Unix timestamp', snap[0] if snap else math.nan)
        yield gauge('refresh_duration_seconds', 'Most recent file refresh duration', duration)
        yield CounterMetricFamily('olist_serving_refresh_errors', 'Failed snapshot reads', value=errors)
        if snap is None:
            return
        _, status, values = snap
        yield gauge('matched', 'Snapshot status MATCHED (not a live reconciliation)', int(status == 'MATCHED'))
        for key, value in values.items():
            yield gauge(key, 'Unified snapshot: ' + key, value)
            if key in MONEY:
                yield gauge(key.removesuffix('_cents') + '_brl', 'Unified snapshot amount in BRL', value / 100)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot', type=Path, default=Path('serving_snapshot.json'))
    parser.add_argument('--port', type=int, default=9105)
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--interval', type=float, default=5)
    parser.add_argument('--max-age', type=float, default=300)
    args = parser.parse_args()
    if not (1 <= args.port <= 65535 and math.isfinite(args.interval) and args.interval > 0 and math.isfinite(args.max_age) and args.max_age > 0):
        parser.error('Invalid port, interval or max-age')
    cfg = get_config()
    logging.basicConfig(level=cfg.logging.level, format=cfg.logging.log_format)
    if not cfg.metrics.enabled:
        parser.error('METRICS_ENABLED is false')
    if args.port in (cfg.metrics.producer_port, cfg.metrics.raw_consumer_port, cfg.metrics.analytics_consumer_port, cfg.metrics.batch_processor_port):
        parser.error('Port conflicts with another configured exporter')
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    exporter = Exporter(args.snapshot, args.max_age)
    registry = CollectorRegistry()
    registry.register(exporter)
    exporter.refresh()
    server, thread = start_http_server(args.port, addr=args.bind, registry=registry)
    LOG.info('Serving Exporter %s listening on %s:%s', VERSION, args.bind, args.port)
    try:
        while not stop.wait(args.interval):
            exporter.refresh()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        LOG.info('Serving Exporter stopped')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
