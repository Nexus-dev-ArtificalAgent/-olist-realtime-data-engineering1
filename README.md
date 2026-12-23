# Olist Real-Time Data Engineering Pipeline

**Version:** v1.0.0 baseline | **Architecture:** Lambda | **Status:** Local development prototype

An end-to-end e-commerce data engineering project that replays historical Olist records as timestamped Kafka events, processes them through independent speed and batch paths, and reconciles their outputs. Operational observability is provided by Prometheus and Grafana. Business intelligence dashboards are intentionally outside the project scope.

## Architecture

![Olist architecture and data flow](docs/architecture.svg)

Solid arrows represent data flow; purple dashed arrows represent operational metrics. The two processing paths use independent Kafka consumer groups. Grafana monitors the pipeline rather than business KPIs.

| Component | Responsibility |
| --- | --- |
| Python replay producer | Validate source contract, generate deterministic event IDs, replay in event-time order at adjustable speed |
| Apache Kafka 3.8 | Event transport, three topics, three partitions per topic |
| Python analytics consumer + SQLite | Near-real-time state and minute-window aggregation |
| Python raw consumer + MinIO | Durable raw event archive in compressed JSONL, organized by topic, partition and offset |
| Python batch processor + ClickHouse 24.8 | Canonical historical events, facts, analytical views and batch audit |
| Reconciliation / unified serving | Compare event identity, business content and window totals; select a single source per window |
| Prometheus 2.54 / Grafana 11.2 | Metrics collection, operational dashboard and alert evaluation |

## Event model

| Kafka topic | Event types | Partition key |
| --- | --- | --- |
| `order-events` | `order.created`, `order.approved` | `order_id` |
| `payment-events` | `payment.recorded` | `order_id` |
| `delivery-events` | `delivery.dispatched`, `delivery.completed` | `order_id` |

The raw envelope (`raw-1.0.0`) includes event identity, event type, order ID, source and producer timestamps, timezone and timestamp-quality metadata, replay run ID and payload. Event IDs are deterministic. Event time is normalized to UTC; payment time is a documented proxy rather than an observed payment timestamp. Ordering is partition-local, not global across Kafka topics.

The speed path stores monetary values in integer cents; the historical path uses decimal values. Minute-window counts and sums support reconciliation and derived averages. Raw archival commits Kafka offsets only after successful durable upload. The batch path separates raw records from canonical events and exposes analytical facts and views without requiring a BI tool.

## Repository layout

```text
src/
  common/       # configuration and event schema
  producer/     # replay producer
  speed/        # analytics consumer
  batch/        # raw consumer, ETL, batch audit exporter
  serving/      # reconciliation, unified serving, exporter
sqlite/init.sql
clickhouse/init.sql
clickhouse/queries.sql
minio/Dockerfile
minio/init-buckets.sh
monitoring/prometheus.yml
monitoring/alert_rules.yml
monitoring/grafana/provisioning/
monitoring/grafana/dashboards/system_monitoring.json
docs/dataset_contract.json
docs/architecture.svg
docker-compose.yml
.env.example
README.md
```

## Local setup (Windows PowerShell)

Prerequisites: Docker Desktop with Compose, Python 3, Git and the original [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Run commands from the repository root. The current deployment is hybrid: infrastructure runs in Docker, Python workers run on the host.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install confluent-kafka==2.16.2 minio==7.2.15 clickhouse-connect==1.14.0 python-dotenv==1.0.1 prometheus-client==0.27.0 tzdata==2026.6
Copy-Item .env.example .env
```

Set private MinIO, ClickHouse and Grafana credentials in `.env`. Never commit that file. Extract the original CSVs into `data/raw/`; retain the frozen `docs/dataset_contract.json` and `sqlite/init.sql` in the repository. The producer checks the source contract, including file integrity and row counts. Do not substitute modified CSVs.

```powershell
docker compose build minio
docker compose up -d
docker compose ps
```

Initialize MinIO using the supplied script from Git Bash with the project virtual environment on PATH (`export PATH="$PWD/.venv/Scripts:$PATH"`, then `bash minio/init-buckets.sh`). On a fresh Kafka instance, create the three topics:

```powershell
foreach ($topic in @('order-events','payment-events','delivery-events')) {
    docker exec olist-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1
}
```

ClickHouse initialization SQL is mounted by Compose and is intended for initial database setup. Existing persistent volumes are not reset by these commands.

## Run the pipeline

Open separate PowerShell terminals with the virtual environment activated. Start both consumers first:

```powershell
python -u -m src.batch.raw_event_consumer
```

```powershell
python -u -m src.speed.analytics_consumer
```

In another terminal, validate the source and run a bounded replay (speed 100 is an illustrative acceleration factor):

```powershell
python -m src.producer.replay_producer --dry-run
python -u -m src.producer.replay_producer --max-events 100 --speed 100
```

Wait for both consumer groups to catch up and for raw buffers to flush. Stop consumers gracefully with Ctrl+C before producing an offline reconciliation snapshot. Run batch ETL and reconciliation:

```powershell
python -m src.batch.batch_processor --dry-run
python -m src.batch.batch_processor
python -m src.serving.reconciliation
python -m src.serving.unified_serving --json serving_snapshot.next.json
if ($LASTEXITCODE -eq 0) {
    Move-Item .\serving_snapshot.next.json .\serving_snapshot.json -Force
}
```

Use a new temporary snapshot filename if a previous failed attempt left one behind. The unified serving command must not read concurrently changing stores; this baseline does not implement a cross-store transactional snapshot. Existing offsets and persisted records affect subsequent runs; the 100-event baseline is not a reset procedure.

Start exporters in separate terminals:

```powershell
python -u -m src.batch.batch_exporter --bind 0.0.0.0
```

```powershell
python -u -m src.serving.serving_exporter --bind 0.0.0.0
```

These endpoints are for trusted local development only. Do not expose them publicly.

## Observability

| Interface | Local endpoint |
| --- | --- |
| Grafana operational dashboard | http://localhost:3000/d/olist-system-monitoring |
| Prometheus targets | http://localhost:9090/targets |
| Prometheus alerts | http://localhost:9090/alerts |
| MinIO console | http://localhost:9001 |
| ClickHouse HTTP | http://localhost:8123 |

Prometheus scrapes producer (9101), raw consumer (9102), speed consumer (9103), batch audit (9104), serving (9105), Kafka exporter (9308, internal), Grafana and itself. Grafana provisions a 68-panel operational dashboard. Fifteen Prometheus alert rules cover availability, lag, processing errors, batch status and snapshot freshness. A stopped finite replay job is not necessarily a failure. A stale serving snapshot is expected when manual refresh is overdue. Alertmanager notification delivery is not configured.

## Observed validation results

The following results were observed during a bounded development replay, not a full-dataset benchmark.

| Check | Observed result |
| --- | ---: |
| Raw archived events / unique Kafka records | 100 / 100 |
| Raw archive objects / verified checksums | 8 / 8 |
| Speed / batch canonical events | 100 / 100 |
| Reconciled minute windows | 47 |
| Missing events / content mismatches / mismatch windows | 0 / 0 / 0 |
| Batch conflicts / rejected events | 0 / 0 |
| Order / item / payment / delivery facts | 37 / 37 / 32 / 3 |
| Reconciliation status | MATCH |
| Prometheus alert rules loaded | 15 |

Raw consumer restart was observed without reconsuming committed records. This is a limited restart check, not a completed deliberate crash-and-recovery test. The sample did not include `delivery.completed` events. No full-load throughput or latency SLA is claimed.

## Assignment coverage and limitations

| Requirement | Current evidence / status |
| --- | --- |
| Adjustable event replay and Kafka event design | Implemented; bounded replay observed |
| Hot path and historical path | Implemented; 100-event sample validated |
| Windowed aggregation | Minute-window counts and sums implemented |
| S3-compatible storage and ClickHouse | Implemented and sample validated |
| Compose, persistence and health checks | Infrastructure services declared in Compose with named volumes and key health checks; Python workers remain host processes |
| Monitoring | Grafana and Prometheus operational; full workload validation pending |
| Deliberate fault injection and correct recovery | Not yet demonstrated end-to-end |
| Single-command startup of the entire system | Not yet met; `docker compose up -d` starts infrastructure only |

Future work: containerize or orchestrate Python workers, automate consistent snapshot publication, test full dataset and deliberate failures, benchmark performance, simplify the monitoring dashboard, and add infrastructure metrics and notification routing. This is a portfolio baseline, not a production-ready deployment.

## Publishing and data safety

Keep source code, schemas, dataset contract, configuration templates and documentation under version control. Exclude `.env`, `.venv/`, caches, original CSV data, runtime SQLite databases, snapshots, logs and local volume contents. Review staged files for credentials before pushing. Dataset attribution belongs to Olist and its original dataset listing; consult its license before redistributing data. No dataset redistribution is required for this repository.
