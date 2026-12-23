"""Olist Batch Audit Exporter V1.0.0. Read-only ClickHouse monitoring."""
from __future__ import annotations
import argparse
import logging
import math
import signal
import threading
import time

from prometheus_client import CollectorRegistry, start_http_server
from prometheus_client.core import GaugeMetricFamily, CounterMetricFamily
from src.common.config import get_config

VERSION = '1.0.0'
LOG = logging.getLogger('olist.batch.exporter')
STATUSES = ('running', 'completed', 'failed')
COUNTS = ('source_object_count', 'raw_event_count', 'canonical_event_count',
          'duplicate_event_count', 'conflicting_event_count', 'rejected_event_count',
          'order_count', 'order_item_count', 'payment_count', 'delivery_count')
# FINAL resolves running/terminal versions before aggregation. One query gives
# consistent audit counts and latest-run values from the same read.
QUERY = f"""
SELECT count(), countIf(status = 'running'), countIf(status = 'completed'),
       countIf(status = 'failed'),
       maxIf(toUnixTimestamp64Micro(completed_at) / 1000000.0, status = 'completed'),
       argMax(tuple(status, toUnixTimestamp64Micro(started_at) / 1000000.0,
                    toUnixTimestamp64Micro(completed_at) / 1000000.0,
                    {', '.join(COUNTS)}), tuple(started_at, batch_id))
FROM batch_runs FINAL
WHERE batch_name = 'olist_batch_etl'
"""


class Exporter:
    def __init__(self, options, max_age):
        self.options, self.max_age = options, max_age
        self.lock = threading.Lock()
        self.snapshot = None
        self.ok = False
        self.errors = 0
        self.duration = 0.0

    def refresh(self):
        start = time.monotonic()
        client = None
        try:
            import clickhouse_connect
            client = clickhouse_connect.get_client(**self.options)
            total, running, completed, failed, last_success, latest = client.query(QUERY).result_rows[0]
            if total != running + completed + failed:
                raise ValueError('Unexpected batch status')
            if total and latest[0] not in STATUSES:
                raise ValueError('Invalid latest status')
            candidate = (time.time(), total, (running, completed, failed), last_success if completed else None, latest if total else None)
            with self.lock:
                previous = self.snapshot
                self.snapshot, self.ok = candidate, True
            if previous is None or previous[1:] != candidate[1:]:
                LOG.info('Batch audit refreshed: runs=%s running=%s completed=%s failed=%s', total, running, completed, failed)
        except Exception as exc:
            with self.lock:
                self.ok = False
                self.errors += 1
            # Avoid logging connection options or credentials.
            LOG.warning('Batch audit refresh failed: %s', type(exc).__name__)
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    LOG.warning('ClickHouse client close failed')
            with self.lock:
                self.duration = time.monotonic() - start

    def collect(self):
        with self.lock:
            snap, ok, errors, duration = self.snapshot, self.ok, self.errors, self.duration
        now = time.time()
        def gauge(name, help_text, value):
            return GaugeMetricFamily('olist_batch_' + name, help_text, value=value)
        age = max(0, now - snap[0]) if snap else math.nan
        yield gauge('audit_available', 'A successful audit read exists', int(snap is not None))
        yield gauge('refresh_success', 'Latest audit read succeeded', int(ok))
        yield gauge('audit_stale', 'Audit unavailable, expired or refresh failed', int(not snap or not ok or age > self.max_age))
        yield gauge('audit_age_seconds', 'Age of cached audit read', age)
        yield gauge('refresh_duration_seconds', 'Latest audit refresh duration', duration)
        yield CounterMetricFamily('olist_batch_refresh_errors', 'Failed audit reads', value=errors)
        if snap is None:
            return
        _, total, statuses, last_success, latest = snap
        yield gauge('runs', 'Persisted distinct batch runs', total)
        family = GaugeMetricFamily('olist_batch_runs_by_status', 'Persisted runs by current status', labels=['status'])
        for status, count in zip(STATUSES, statuses):
            family.add_metric([status], count)
        yield family
        yield gauge('last_success_timestamp_seconds', 'Latest completed batch timestamp', last_success if last_success is not None else math.nan)
        yield gauge('last_success_age_seconds', 'Age of latest completed batch', max(0, now - last_success) if last_success is not None else math.nan)
        yield gauge('latest_run_available', 'At least one audited run exists', int(latest is not None))
        if latest is None:
            return
        status, started, ended, *counts = latest
        family = GaugeMetricFamily('olist_batch_latest_status', 'Latest started batch status', labels=['status'])
        for name in STATUSES:
            family.add_metric([name], int(name == status))
        yield family
        yield gauge('latest_started_timestamp_seconds', 'Latest batch start timestamp', started)
        yield gauge('latest_completed_timestamp_seconds', 'Latest batch terminal timestamp', ended if ended is not None else math.nan)
        yield gauge('latest_duration_seconds', 'Elapsed or terminal duration of latest batch', max(0, (ended if ended is not None else now) - started))
        for name, value in zip(COUNTS, counts):
            yield gauge('latest_' + name, 'Latest audited run: ' + name, value)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int)
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--interval', type=float, default=15)
    parser.add_argument('--max-age', type=float, default=60)
    args = parser.parse_args()
    cfg = get_config(require_clickhouse=True)
    logging.basicConfig(level=cfg.logging.level, format=cfg.logging.log_format)
    port = cfg.metrics.batch_exporter_port if args.port is None else args.port
    if not (1 <= port <= 65535 and math.isfinite(args.interval) and args.interval > 0 and math.isfinite(args.max_age) and args.max_age > args.interval):
        parser.error('Invalid port, interval or max-age (must exceed interval)')
    if not cfg.metrics.enabled:
        parser.error('METRICS_ENABLED is false')
    if port in (cfg.metrics.producer_port, cfg.metrics.raw_consumer_port, cfg.metrics.analytics_consumer_port, cfg.metrics.serving_exporter_port):
        parser.error('Port conflicts with another configured exporter')
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    exporter = Exporter(cfg.require_clickhouse().client_options(), args.max_age)
    registry = CollectorRegistry()
    registry.register(exporter)
    server, thread = start_http_server(port, addr=args.bind, registry=registry)
    LOG.info('Batch Exporter %s listening on %s:%s', VERSION, args.bind, port)
    try:
        while not stop.is_set():
            exporter.refresh()
            stop.wait(args.interval)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        LOG.info('Batch Exporter stopped')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
