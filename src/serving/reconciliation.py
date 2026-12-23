"""Olist reconciliation V1.0.0: read-only, offline snapshot comparison.
Pause replay, let both consumers catch up, stop writers and finish batch ETL first.
Exit 0=match, 1=execution error, 2=mismatch, 3=no comparable events.
"""
from __future__ import annotations
import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import json
import sqlite3
from pathlib import Path

from src.common.config import get_config

VERSION = "1.0.0"
COUNTS = ("order_created_count", "order_approved_count", "order_item_count",
          "payment_record_count", "delivery_dispatched_count",
          "delivery_completed_count", "delivery_with_estimate_count", "late_delivery_count")
MONEY = ("gmv_cents", "freight_cents", "payment_total_cents")
METRICS = COUNTS + MONEY
IDENTITY = ("event_id", "business_content_hash", "event_type", "kafka_topic",
            "kafka_partition", "kafka_offset")

def cents(value):
    amount = Decimal(str(value)) * 100
    if not amount.is_finite() or amount != amount.to_integral_value():
        raise ValueError("Non-integral cent value")
    return int(amount)

def minute_bound(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None or dt.second or dt.microsecond:
        raise ValueError("Bounds must be timezone-aware and minute aligned")
    return int(dt.timestamp())

def event_bound(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000000Z")

def compare(speed_events, batch_events, speed_metrics, batch_metrics, limit):
    def index(rows):
        result = {}
        for eid, digest, kind, topic, partition, offset in rows:
            key = str(eid)
            if key in result:
                raise ValueError(f"Duplicate canonical event: {key}")
            result[key] = (digest.decode("ascii") if isinstance(digest, bytes) else str(digest),
                           str(kind), str(topic), int(partition), int(offset))
        return result
    a, b = index(speed_events), index(batch_events)
    only_a, only_b = sorted(a.keys()-b.keys()), sorted(b.keys()-a.keys())
    content = sorted(k for k in a.keys() & b.keys() if a[k][:2] != b[k][:2])
    transport = sorted(k for k in a.keys() & b.keys() if a[k][2:] != b[k][2:])
    x, y = dict(speed_metrics), dict(batch_metrics)
    totals_a, totals_b = Counter(), Counter()
    differences = []
    mismatch_windows = 0
    for w in sorted(x.keys() | y.keys()):
        av, bv = x.get(w, (0,)*len(METRICS)), y.get(w, (0,)*len(METRICS))
        totals_a.update(dict(zip(METRICS,av)))
        totals_b.update(dict(zip(METRICS,bv)))
        diff = {k: {"speed": i, "batch": j, "delta": j-i}
                for k,i,j in zip(METRICS,av,bv) if i != j}
        if diff:
            mismatch_windows += 1
            if len(differences)<limit:
                differences.append({"window_utc": event_bound(w), "metrics": diff})
    mismatch = bool(only_a or only_b or content or mismatch_windows)
    status = "MISMATCH" if mismatch else ("MATCH" if a else "NO_DATA")
    return {"status": status, "speed_events": len(a), "batch_events": len(b),
            "only_speed": len(only_a), "only_batch": len(only_b),
            "content_mismatches": len(content), "transport_differences": len(transport),
            "samples": {"only_speed": only_a[:limit], "only_batch": only_b[:limit],
                        "content": content[:limit], "transport": transport[:limit]},
            "windows": len(x.keys() | y.keys()), "mismatch_windows": mismatch_windows,
            "window_samples": differences,
            "totals": {k: {"speed": totals_a[k], "batch": totals_b[k],
                           "delta": totals_b[k]-totals_a[k]} for k in METRICS}}

def run(cfg, start, end, limit):
    import clickhouse_connect
    sf = " WHERE event_time >= ? AND event_time < ?" if start is not None else ""
    cf = " WHERE event_time >= toDateTime({start:Int64}, 'UTC') AND event_time < toDateTime({end:Int64}, 'UTC')" if start is not None else ""
    sw = " WHERE window_start >= ? AND window_start < ?" if start is not None else ""
    cw = " WHERE window_start_epoch >= {start:Int64} AND window_start_epoch < {end:Int64}" if start is not None else ""
    params = {"start": start, "end": end} if start is not None else {}
    bounds = (start,end) if start is not None else ()
    times = tuple(map(event_bound,bounds))
    cols = ", ".join(IDENTITY)
    with closing(sqlite3.connect(**cfg.require_sqlite().connection_options(read_only=True))) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if db.execute("PRAGMA user_version").fetchone()[0] != 10100:
            raise ValueError("Expected SQLite schema 1.1.0")
        a = db.execute("SELECT "+cols+" FROM processed_events"+sf,times).fetchall()
        x = [(int(r[0]),tuple(map(int,r[1:]))) for r in db.execute(
            "SELECT window_start, "+", ".join(METRICS)+" FROM metrics_1m"+sw,bounds)]
        speed_conflicts = db.execute("SELECT count(*) FROM event_conflicts WHERE resolution_status='unresolved'").fetchone()[0]
        ch = clickhouse_connect.get_client(**cfg.require_clickhouse().client_options(), settings={"readonly": 1})
        try:
            b = ch.query("SELECT "+cols+" FROM v_canonical_events"+cf,parameters=params).result_rows
            y = [(int(r[0]),tuple(map(int,r[1:9]))+tuple(map(cents,r[9:])))
                 for r in ch.query("SELECT window_start_epoch, "+", ".join(COUNTS)+
                     ", gmv, freight_value, payment_total FROM v_metrics_1m"+cw,
                     parameters=params).result_rows]
            batch_conflicts = ch.query("SELECT count() FROM v_conflicting_events").result_rows[0][0]
            batch_logged_conflicts = ch.query("SELECT count() FROM event_conflicts FINAL WHERE resolution_status = 'unresolved'").result_rows[0][0]
            latest = ch.query("SELECT status FROM batch_runs FINAL ORDER BY started_at DESC LIMIT 1").result_rows
        finally:
            ch.close()
    result = compare(a,b,x,y,limit)
    result.update(version=VERSION, scope={"start_utc": event_bound(start) if start is not None else None,
                  "end_utc_exclusive": event_bound(end) if end is not None else None},
                  speed_conflicts=speed_conflicts, batch_conflicts=batch_conflicts,
                  batch_logged_conflicts=batch_logged_conflicts,
                  conflict_scope="global", transport_differences_are_diagnostic=True,
                  latest_batch_status=str(latest[0][0]) if latest else None)
    if speed_conflicts or batch_conflicts or batch_logged_conflicts or result["latest_batch_status"] != "completed":
        result["status"] = "MISMATCH"
    return result

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", help="Inclusive ISO-8601 minute with timezone")
    parser.add_argument("--end", help="Exclusive ISO-8601 minute with timezone")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--json", type=Path, help="Optional local report path")
    args = parser.parse_args()
    try:
        if bool(args.start)!=bool(args.end) or args.limit<0:
            raise ValueError("Supply both bounds or neither; limit must be nonnegative")
        start,end = (minute_bound(args.start),minute_bound(args.end)) if args.start else (None,None)
        if start is not None and start>=end:
            raise ValueError("Start must precede end")
        cfg = get_config(require_sqlite=True,require_clickhouse=True)
        result = run(cfg,start,end,args.limit)
        report = json.dumps(result,indent=2,ensure_ascii=False)
        print(report)
        if args.json:
            with args.json.open("x",encoding="utf-8") as f:
                f.write(report+"\n")
        return {"MATCH":0,"MISMATCH":2,"NO_DATA":3}[result["status"]]
    except Exception as exc:
        print(f"Reconciliation failed: {type(exc).__name__}: {exc}")
        return 1

if __name__ == "__main__":
    raise SystemExit(main())
