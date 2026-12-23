"""Olist Kafka -> MinIO raw archive, V1.1.0. Run from project root as a module."""
from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import io
import json
import logging
import signal
import time
from datetime import datetime, timezone
from threading import Event

VERSION = '1.1.0'
STORAGE_SCHEMA_VERSION = '1.0.0'
LOG = logging.getLogger('olist.batch.raw')


def b64(value):
    return None if value is None else base64.b64encode(value).decode('ascii')


def record(message):
    timestamp_type, timestamp = message.timestamp()
    return {
        'storage_schema_version': STORAGE_SCHEMA_VERSION,
        'kafka': {'topic': message.topic(), 'partition': message.partition(),
                  'offset': message.offset(), 'timestamp_ms': timestamp if timestamp >= 0 else None,
                  'timestamp_type': timestamp_type, 'key_base64': b64(message.key()),
                  'headers': [{'key': k, 'value_base64': b64(v)} for k, v in (message.headers() or [])]},
        'ingestion_time': datetime.now(timezone.utc).isoformat(),
        'value_encoding': 'base64', 'value_base64': b64(message.value()),
    }


def encode(rows):
    # Ingestion time is deliberately excluded from identity, not from storage.
    def line(row):
        return json.dumps(row, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode()
    identity = b'\n'.join(line({k: v for k, v in r.items() if k != 'ingestion_time'}) for r in rows)
    data = gzip.compress(b''.join(line(r) + b'\n' for r in rows), mtime=0)
    return data, hashlib.sha256(identity).hexdigest()


def object_key(rows):
    first, last = rows[0]['kafka'], rows[-1]['kafka']
    return f"raw/{first['topic']}/partition={first['partition']}/offset-{first['offset']:012d}-{last['offset']:012d}.jsonl.gz"


class Metrics:
    def __init__(self, enabled, port):
        self.items = {}
        if enabled:
            from prometheus_client import Counter, Gauge, Histogram, start_http_server
            for name in ('received', 'stored', 'objects', 'committed', 'retries', 'commit_failures', 'errors'):
                self.items[name] = Counter('olist_raw_' + name + '_total', name)
            self.items['buffered'] = Gauge('olist_raw_buffered_records', 'Buffered records')
            self.items['lag'] = Gauge('olist_raw_consumer_lag', 'Estimated offset lag', ['topic', 'partition'])
            self.items['lag_valid'] = Gauge('olist_raw_lag_sample_valid', 'Latest lag sample valid', ['topic', 'partition'])
            self.items['lag_timestamp'] = Gauge('olist_raw_lag_sample_timestamp_seconds', 'Last valid lag sample Unix time', ['topic', 'partition'])
            self.items['lag_errors'] = Counter('olist_raw_lag_sample_errors_total', 'Lag sampling exceptions')
            self.items['assigned'] = Gauge('olist_raw_assigned_partitions', 'Owned partitions')
            self.items['upload'] = Histogram('olist_raw_upload_seconds', 'Archive operation latency')
            start_http_server(port)
            LOG.info('Metrics listening on %s', port)

    def inc(self, name, amount=1):
        if name in self.items:
            self.items[name].inc(amount)

    def set(self, name, value):
        if name in self.items:
            self.items[name].set(value)


class Archive:
    def __init__(self, client, bucket, missing_error):
        self.client, self.bucket, self.missing_error = client, bucket, missing_error

    def read(self, key):
        response = self.client.get_object(self.bucket, key)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()

    def store(self, rows):
        key = object_key(rows)
        data, identity = encode(rows)
        try:
            existing = self.read(key)
        except self.missing_error as exc:
            if exc.code not in ('NoSuchKey', 'NoSuchObject'):
                raise
            self.client.put_object(self.bucket, key, io.BytesIO(data), len(data),
                                   content_type='application/gzip',
                                   metadata={'sha256': hashlib.sha256(data).hexdigest(), 'record-sha256': identity})
            if self.read(key) != data:
                raise RuntimeError(f'Upload verification failed: {key}')
            return key, True
        old_rows = [json.loads(line) for line in gzip.decompress(existing).splitlines()]
        if encode(old_rows)[1] != identity:
            raise RuntimeError(f'Object identity conflict: {key}')
        return key, False


class Runner:
    def __init__(self, consumer, archive, processing, metrics, tp, stop):
        self.consumer, self.archive, self.cfg = consumer, archive, processing
        self.metrics, self.tp, self.stop = metrics, tp, stop
        self.buffers = {}
        self.started = {}
        self.owned = set()
        self.fatal = None
        self.received = self.committed = 0

    def size(self):
        return sum(map(len, self.buffers.values()))

    def discard(self, key):
        self.buffers.pop(key, None)
        self.started.pop(key, None)
        self.metrics.set('buffered', self.size())

    def assign(self, consumer, partitions):
        self.owned.update((p.topic, p.partition) for p in partitions)
        self.metrics.set('assigned', len(self.owned))
        if 'lag' in self.metrics.items:
            for p in partitions:
                labels = (p.topic, str(p.partition))
                self.metrics.items['lag'].labels(*labels).set(float('nan'))
                self.metrics.items['lag_valid'].labels(*labels).set(0)
                self.metrics.items['lag_timestamp'].labels(*labels).set(0)
        LOG.info('Assigned partitions: %s', partitions)

    def revoke(self, consumer, partitions):
        # Do not perform network writes in rebalance callbacks. Uncommitted data replays.
        for p in partitions:
            key = (p.topic, p.partition)
            LOG.warning('Revoked %s; discarding %s uncommitted buffered records', key, len(self.buffers.get(key, [])))
            self.discard(key)
            self.owned.discard(key)
            if 'lag' in self.metrics.items:
                for name in ('lag', 'lag_valid', 'lag_timestamp'):
                    self.metrics.items[name].remove(p.topic, str(p.partition))
        self.metrics.set('assigned', len(self.owned))

    def lost(self, consumer, partitions):
        self.revoke(consumer, partitions)

    def add(self, message):
        key = (message.topic(), message.partition())
        if key not in self.owned:
            raise RuntimeError(f'Message from unowned partition: {key}')
        rows = self.buffers.setdefault(key, [])
        if rows and message.offset() <= rows[-1]['kafka']['offset']:
            raise RuntimeError(f'Non-increasing offset: {key}')
        self.started.setdefault(key, time.monotonic())
        rows.append(record(message))
        self.received += 1
        self.metrics.inc('received')
        self.metrics.set('buffered', self.size())

    def flush(self, key):
        rows = self.buffers.get(key)
        if not rows or key not in self.owned:
            return
        LOG.info('Flushing %s records=%s offsets=%s..%s', key, len(rows), rows[0]['kafka']['offset'], rows[-1]['kafka']['offset'])
        for attempt in range(self.cfg.max_retries + 1):
            try:
                start = time.monotonic()
                name, created = self.archive.store(rows)
                if 'upload' in self.metrics.items:
                    self.metrics.items['upload'].observe(time.monotonic() - start)
                break
            except Exception:
                if attempt == self.cfg.max_retries or self.stop.is_set():
                    raise
                self.metrics.inc('retries')
                LOG.warning('Archive attempt %s failed; offset not committed', attempt + 1, exc_info=True)
                self.stop.wait(self.cfg.retry_interval_seconds)
        self.metrics.inc('stored', len(rows))
        if created:
            self.metrics.inc('objects')
        LOG.info('Archive verified: %s created=%s', name, created)
        next_offset = rows[-1]['kafka']['offset'] + 1
        try:
            result = self.consumer.commit(offsets=[self.tp(*key, next_offset)], asynchronous=False)
            if not result or len(result) != 1 or result[0].error is not None or (result[0].topic, result[0].partition, result[0].offset) != (*key, next_offset):
                raise RuntimeError(f'Commit not confirmed: {result}')
        except Exception:
            self.metrics.inc('commit_failures')
            raise
        self.committed += len(rows)
        self.metrics.inc('committed', len(rows))
        self.discard(key)
        LOG.info('Offset committed: %s next_offset=%s', key, next_offset)

    def heartbeat(self):
        LOG.info('Heartbeat received=%s committed=%s buffered=%s assigned=%s', self.received, self.committed, self.size(), len(self.owned))
        if 'lag' in self.metrics.items:
            for topic, partition in self.owned:
                self.metrics.items['lag_valid'].labels(topic, str(partition)).set(0)
            try:
                offsets = self.consumer.committed([self.tp(*k) for k in sorted(self.owned)], timeout=3) if self.owned else []
                for p in offsets:
                    low, high = self.consumer.get_watermark_offsets(p, timeout=2, cached=True)
                    if high >= 0 and low >= 0 and p.offset >= 0:
                        self.metrics.items['lag'].labels(p.topic, str(p.partition)).set(max(0, high - p.offset))
                        self.metrics.items['lag_timestamp'].labels(p.topic, str(p.partition)).set(time.time())
                        self.metrics.items['lag_valid'].labels(p.topic, str(p.partition)).set(1)
            except Exception:
                self.metrics.inc('lag_errors')
                LOG.warning('Lag sample unavailable', exc_info=True)

    def run(self, topics, kafka_error):
        self.consumer.subscribe(list(topics), on_assign=self.assign, on_revoke=self.revoke, on_lost=self.lost)
        LOG.info('Subscribed to %s; waiting for Kafka messages', topics)
        heartbeat_at = time.monotonic() + 10
        try:
            while not self.stop.is_set():
                message = self.consumer.poll(min(self.cfg.poll_timeout_seconds, self.cfg.flush_interval_seconds))
                if message is not None:
                    if message.error():
                        if message.error().code() != kafka_error._PARTITION_EOF:
                            raise RuntimeError(str(message.error()))
                    else:
                        self.add(message)
                now = time.monotonic()
                for key in list(self.buffers):
                    if len(self.buffers[key]) >= self.cfg.batch_size or now - self.started[key] >= self.cfg.flush_interval_seconds:
                        self.flush(key)
                if now >= heartbeat_at:
                    self.heartbeat()
                    heartbeat_at = now + 10
            LOG.info('Shutdown requested; flushing owned partitions')
            for key in list(self.buffers):
                self.flush(key)
        except Exception:
            self.metrics.inc('errors')
            LOG.exception('Stopping safely; uncommitted records will replay')
            raise
        finally:
            self.consumer.close()
            LOG.info('Stopped received=%s committed=%s', self.received, self.committed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--no-metrics', action='store_true')
    args = parser.parse_args()
    from confluent_kafka import Consumer, TopicPartition, KafkaError
    from minio import Minio
    from minio.error import S3Error
    import urllib3
    from src.common.config import get_config
    cfg = get_config(require_minio=True)
    logging.basicConfig(level=cfg.logging.level, format=cfg.logging.log_format)
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    m = cfg.require_minio()
    http = urllib3.PoolManager(timeout=urllib3.Timeout(connect=m.connect_timeout_seconds, read=m.read_timeout_seconds), retries=False)
    client = Minio(**m.client_options(), http_client=http)
    if not client.bucket_exists(m.bucket):
        raise RuntimeError(f'Missing bucket: {m.bucket}')
    metrics = Metrics(cfg.metrics.enabled and not args.no_metrics, cfg.metrics.raw_consumer_port)
    options = cfg.kafka.consumer_options(cfg.kafka.raw_consumer_group)
    options['auto.offset.reset'] = 'earliest'
    options['partition.assignment.strategy'] = 'range'
    LOG.info('Raw Event Consumer V%s group=%s bucket=%s batch=%s flush=%ss', VERSION, cfg.kafka.raw_consumer_group, m.bucket, cfg.processing.batch_size, cfg.processing.flush_interval_seconds)
    consumer = Consumer(options)
    Runner(consumer, Archive(client, m.bucket, S3Error), cfg.processing, metrics, TopicPartition, stop).run(cfg.kafka.topics.all_topics(), KafkaError)


if __name__ == '__main__':
    main()
