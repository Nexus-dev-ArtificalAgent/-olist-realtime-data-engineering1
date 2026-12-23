"""
OLIST REALTIME PROJECT

Module  : Common Configuration
File    : src/common/config.py
Version : 1.2.0
Phase   : 04.1 - Common Core

Purpose:
    Centralized, typed and validated configuration for
    the Olist Lambda Architecture.

Design principles:
    - Single Source of Truth
    - Environment-driven configuration
    - Immutable configuration objects
    - Lazy initialization
    - Fail-fast validation
    - Secret protection
    - Host and Docker compatibility
    - No network side effects during import
"""

from __future__ import annotations

import math
import os
import re

from dataclasses import dataclass, field
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Mapping

from dotenv import dotenv_values


# ============================================================
# 1. MODULE CONSTANTS
# ============================================================

CONFIG_VERSION = "1.2.0"

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_ENV_FILE = PROJECT_ROOT / ".env"


# ============================================================
# 2. CONFIGURATION EXCEPTION
# ============================================================

class ConfigError(ValueError):
    """Raised when application configuration is invalid."""


# ============================================================
# 3. RUNTIME ENVIRONMENT
# ============================================================

class RuntimeEnvironment(str, Enum):
    HOST = "host"
    DOCKER = "docker"


# ============================================================
# 4. ENVIRONMENT LOADER
# ============================================================

class EnvReader:
    """
    Read configuration values with explicit type validation.

    Priority:
        1. Operating system environment variables
        2. Values from .env
        3. Application defaults
    """

    def __init__(self, values: Mapping[str, str]) -> None:
        self._values = dict(values)

    def string(
        self,
        name: str,
        default: str | None = None,
    ) -> str:

        value = self._values.get(name, default)

        if value is None or not value.strip():
            raise ConfigError(
                f"Missing or empty configuration: {name}"
            )

        return value.strip()

    def secret(self, name: str) -> str:

        value = self._values.get(name)

        if value is None or not value.strip():
            raise ConfigError(
                f"Missing required secret: {name}"
            )

        return value

    def integer(
        self,
        name: str,
        default: int,
        minimum: int | None = None,
        maximum: int | None = None,
    ) -> int:

        raw_value = self.string(name, str(default))

        try:
            value = int(raw_value)
        except ValueError:
            raise ConfigError(
                f"{name} must be an integer."
            ) from None

        if minimum is not None and value < minimum:
            raise ConfigError(
                f"{name} must be >= {minimum}."
            )

        if maximum is not None and value > maximum:
            raise ConfigError(
                f"{name} must be <= {maximum}."
            )

        return value

    def floating(
        self,
        name: str,
        default: float,
        minimum: float | None = None,
    ) -> float:

        raw_value = self.string(name, str(default))

        try:
            value = float(raw_value)
        except ValueError:
            raise ConfigError(
                f"{name} must be a number."
            ) from None

        if not math.isfinite(value):
            raise ConfigError(
                f"{name} must be a finite number."
            )

        if minimum is not None and value < minimum:
            raise ConfigError(
                f"{name} must be >= {minimum}."
            )

        return value

    def boolean(
        self,
        name: str,
        default: bool,
    ) -> bool:

        raw_value = self.string(
            name,
            "true" if default else "false",
        ).lower()

        if raw_value in {"true", "1", "yes", "on"}:
            return True

        if raw_value in {"false", "0", "no", "off"}:
            return False

        raise ConfigError(
            f"{name} must be a valid boolean."
        )

    def choice(
        self,
        name: str,
        default: str,
        allowed: set[str],
    ) -> str:

        value = self.string(name, default).lower()

        if value not in allowed:
            raise ConfigError(
                f"{name} must be one of: "
                f"{', '.join(sorted(allowed))}."
            )

        return value

    def path(
        self,
        name: str,
        default: Path,
    ) -> Path:

        raw_value = self.string(name, str(default))

        path = Path(raw_value).expanduser()

        if not path.is_absolute():
            path = PROJECT_ROOT / path

        return path.resolve()


def load_environment(
    env_file: Path = DEFAULT_ENV_FILE,
    overrides: Mapping[str, str] | None = None,
) -> EnvReader:
    """
    Load environment configuration without modifying os.environ.

    Explicit overrides are intended for testing and controlled
    application initialization.
    """

    values: dict[str, str] = {}

    if env_file.is_file():

        file_values = dotenv_values(
            dotenv_path=env_file,
            encoding="utf-8-sig",
            interpolate=False,
        )

        values.update(
            {
                key: value
                for key, value in file_values.items()
                if value is not None
            }
        )

    values.update(os.environ)

    if overrides is not None:
        values.update(overrides)

    return EnvReader(values)


# ============================================================
# 5. PROJECT CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class ProjectConfig:

    root_dir: Path
    data_dir: Path
    raw_data_dir: Path
    docs_dir: Path
    runtime: RuntimeEnvironment


# ============================================================
# 6. KAFKA TOPIC REGISTRY
# ============================================================

@dataclass(frozen=True, slots=True)
class KafkaTopics:

    order_events: str = "order-events"
    payment_events: str = "payment-events"
    delivery_events: str = "delivery-events"

    message_key_field: str = "order_id"

    partitions: int = 3
    replication_factor: int = 1

    retention_ms: int = 604800000
    cleanup_policy: str = "delete"

    def all_topics(self) -> tuple[str, ...]:

        return (
            self.order_events,
            self.payment_events,
            self.delivery_events,
        )


# ============================================================
# 7. KAFKA CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class KafkaConfig:

    bootstrap_servers: str

    raw_consumer_group: str
    analytics_consumer_group: str

    auto_offset_reset: str

    session_timeout_ms: int
    max_poll_interval_ms: int

    topics: KafkaTopics = field(
        default_factory=KafkaTopics
    )

    def producer_options(self) -> dict[str, object]:
        """
        Configuration compatible with confluent-kafka Producer.
        """

        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": "olist-replay-producer",
            "acks": "all",
            "enable.idempotence": True,
        }

    def consumer_options(
        self,
        group_id: str,
    ) -> dict[str, object]:
        """
        Configuration compatible with confluent-kafka Consumer.
        """

        if not group_id.strip():
            raise ConfigError(
                "Kafka consumer group cannot be empty."
            )

        return {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": self.auto_offset_reset,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "session.timeout.ms": self.session_timeout_ms,
            "max.poll.interval.ms": self.max_poll_interval_ms,
        }


# ============================================================
# 8. MINIO CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class MinioConfig:

    endpoint: str

    access_key: str = field(repr=False)
    secret_key: str = field(repr=False)

    bucket: str
    secure: bool

    connect_timeout_seconds: float
    read_timeout_seconds: float

    def client_options(self) -> dict[str, object]:
        """
        Connection options for the MinIO Python SDK.

        Never log the returned dictionary.
        """

        return {
            "endpoint": self.endpoint,
            "access_key": self.access_key,
            "secret_key": self.secret_key,
            "secure": self.secure,
        }


# ============================================================
# 9. CLICKHOUSE CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class ClickHouseConfig:

    host: str
    http_port: int
    native_port: int

    database: str

    username: str = field(repr=False)
    password: str = field(repr=False)

    secure: bool

    connect_timeout_seconds: int
    query_timeout_seconds: int

    def client_options(self) -> dict[str, object]:
        """
        Configuration compatible with clickhouse-connect.

        Never log the returned dictionary.
        """

        return {
            "host": self.host,
            "port": self.http_port,
            "database": self.database,
            "username": self.username,
            "password": self.password,
            "secure": self.secure,
            "connect_timeout": self.connect_timeout_seconds,
            "send_receive_timeout": self.query_timeout_seconds,
        }


# ============================================================
# 9A. SQLITE SERVING STORE CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class SQLiteConfig:
    """Local embedded serving store for the speed layer."""

    database_path: Path
    schema_path: Path
    busy_timeout_ms: int
    journal_mode: str = "WAL"
    synchronous: str = "FULL"

    @property
    def timeout_seconds(self) -> float:
        return self.busy_timeout_ms / 1000.0

    def connection_options(self, *, read_only: bool = False) -> dict[str, object]:
        """Options for sqlite3.connect; does not open a connection."""
        return {
            "database": (
                self.database_path.as_uri() + "?mode=ro"
                if read_only else str(self.database_path)
            ),
            "timeout": self.timeout_seconds,
            "uri": read_only,
        }


# ============================================================
# 10. OLIST DATASET CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class DatasetConfig:

    directory: Path

    orders_file: str = "olist_orders_dataset.csv"

    order_items_file: str = (
        "olist_order_items_dataset.csv"
    )

    order_payments_file: str = (
        "olist_order_payments_dataset.csv"
    )

    customers_file: str = "olist_customers_dataset.csv"

    products_file: str = "olist_products_dataset.csv"

    sellers_file: str = "olist_sellers_dataset.csv"

    order_reviews_file: str = (
        "olist_order_reviews_dataset.csv"
    )

    geolocation_file: str = (
        "olist_geolocation_dataset.csv"
    )

    category_translation_file: str = (
        "product_category_name_translation.csv"
    )

    @property
    def orders_path(self) -> Path:
        return self.directory / self.orders_file

    @property
    def order_items_path(self) -> Path:
        return self.directory / self.order_items_file

    @property
    def order_payments_path(self) -> Path:
        return self.directory / self.order_payments_file

    @property
    def customers_path(self) -> Path:
        return self.directory / self.customers_file

    @property
    def products_path(self) -> Path:
        return self.directory / self.products_file

    @property
    def sellers_path(self) -> Path:
        return self.directory / self.sellers_file

    @property
    def order_reviews_path(self) -> Path:
        return self.directory / self.order_reviews_file

    @property
    def geolocation_path(self) -> Path:
        return self.directory / self.geolocation_file

    @property
    def category_translation_path(self) -> Path:
        return self.directory / self.category_translation_file

    def required_files(self) -> tuple[Path, ...]:
        """
        Minimum dataset files for the planned replay pipeline.
        """

        return (
            self.orders_path,
            self.order_items_path,
            self.order_payments_path,
            self.customers_path,
            self.products_path,
            self.sellers_path,
            self.category_translation_path,
        )

    def validate_files(self) -> None:

        missing_files = [
            path.name
            for path in self.required_files()
            if not path.is_file()
        ]

        if missing_files:

            raise ConfigError(
                "Missing required Olist dataset files: "
                + ", ".join(missing_files)
            )


# ============================================================
# 11. REPLAY CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class ReplayConfig:

    speed_multiplier: float

    max_sleep_seconds: float

    producer_flush_timeout_seconds: float

    source_timezone: str


# ============================================================
# 12. PROCESSING CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class ProcessingConfig:

    batch_size: int

    flush_interval_seconds: float

    poll_timeout_seconds: float

    max_retries: int

    retry_interval_seconds: float


# ============================================================
# 13. LOGGING CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class LoggingConfig:

    level: str

    log_format: str = (
        "%(asctime)s "
        "[%(levelname)s] "
        "[%(name)s] "
        "%(message)s"
    )


# ============================================================
# 14. METRICS CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class MetricsConfig:

    enabled: bool

    producer_port: int

    raw_consumer_port: int

    analytics_consumer_port: int

    batch_processor_port: int

    prometheus_url: str

    grafana_url: str

    serving_exporter_port: int = 9105

    @property
    def batch_exporter_port(self) -> int:
        """Reuse the reserved batch metrics port for the audit exporter."""
        return self.batch_processor_port


# ============================================================
# 15. APPLICATION CONFIGURATION
# ============================================================

@dataclass(frozen=True, slots=True)
class AppConfig:

    project: ProjectConfig

    kafka: KafkaConfig

    dataset: DatasetConfig

    replay: ReplayConfig

    processing: ProcessingConfig

    logging: LoggingConfig

    metrics: MetricsConfig

    minio: MinioConfig | None = None

    clickhouse: ClickHouseConfig | None = None

    sqlite: SQLiteConfig | None = None

    def require_sqlite(self) -> SQLiteConfig:
        if self.sqlite is None:
            raise ConfigError("SQLite configuration was not requested.")
        return self.sqlite

    def require_minio(self) -> MinioConfig:

        if self.minio is None:
            raise ConfigError(
                "MinIO configuration was not requested."
            )

        return self.minio

    def require_clickhouse(self) -> ClickHouseConfig:

        if self.clickhouse is None:
            raise ConfigError(
                "ClickHouse configuration was not requested."
            )

        return self.clickhouse


# ============================================================
# 16. CONFIGURATION VALIDATORS
# ============================================================

def validate_minio_endpoint(endpoint: str) -> None:

    if not re.fullmatch(
        r"[A-Za-z0-9.-]+:\d+",
        endpoint,
    ):
        raise ConfigError(
            "MINIO_ENDPOINT must use host:port format."
        )

    port = int(endpoint.rsplit(":", 1)[1])

    if not 1 <= port <= 65535:
        raise ConfigError(
            "MINIO_ENDPOINT contains an invalid port."
        )


def validate_bucket_name(bucket: str) -> None:

    if not re.fullmatch(
        r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]",
        bucket,
    ):
        raise ConfigError(
            "MINIO_BUCKET must be a valid S3 bucket name."
        )

    if ".." in bucket:
        raise ConfigError(
            "MINIO_BUCKET cannot contain consecutive dots."
        )

    if re.fullmatch(
        r"\d+\.\d+\.\d+\.\d+",
        bucket,
    ):
        raise ConfigError(
            "MINIO_BUCKET cannot use an IP address format."
        )


def validate_consumer_groups(
    kafka: KafkaConfig,
) -> None:

    if (
        kafka.raw_consumer_group
        == kafka.analytics_consumer_group
    ):
        raise ConfigError(
            "Raw and analytics consumer groups "
            "must be different."
        )


def validate_metrics_ports(
    metrics: MetricsConfig,
) -> None:

    if not metrics.enabled:
        return

    ports = (
        metrics.producer_port,
        metrics.raw_consumer_port,
        metrics.analytics_consumer_port,
        metrics.batch_processor_port,
        metrics.serving_exporter_port,
    )

    if len(set(ports)) != len(ports):

        raise ConfigError(
            "Application metrics ports must be unique."
        )


# ============================================================
# 17. CONFIGURATION FACTORIES
# ============================================================

def build_project_config(
    env: EnvReader,
) -> ProjectConfig:

    runtime = RuntimeEnvironment(
        env.choice(
            "APP_RUNTIME",
            "host",
            {"host", "docker"},
        )
    )

    data_dir = env.path(
        "DATA_DIR",
        PROJECT_ROOT / "data",
    )

    raw_data_dir = env.path(
        "DATASET_DIR",
        data_dir / "raw",
    )

    return ProjectConfig(
        root_dir=PROJECT_ROOT,
        data_dir=data_dir,
        raw_data_dir=raw_data_dir,
        docs_dir=PROJECT_ROOT / "docs",
        runtime=runtime,
    )


def build_kafka_config(
    env: EnvReader,
    runtime: RuntimeEnvironment,
) -> KafkaConfig:

    default_bootstrap = (
        "kafka:29092"
        if runtime == RuntimeEnvironment.DOCKER
        else "localhost:9092"
    )

    config = KafkaConfig(

        bootstrap_servers=env.string(
            "KAFKA_BOOTSTRAP_SERVERS",
            default_bootstrap,
        ),

        raw_consumer_group=env.string(
            "KAFKA_RAW_CONSUMER_GROUP",
            "olist-raw-consumer-v1",
        ),

        analytics_consumer_group=env.string(
            "KAFKA_ANALYTICS_CONSUMER_GROUP",
            "olist-analytics-consumer-v1",
        ),

        auto_offset_reset=env.choice(
            "KAFKA_AUTO_OFFSET_RESET",
            "earliest",
            {"earliest", "latest", "error"},
        ),

        session_timeout_ms=env.integer(
            "KAFKA_SESSION_TIMEOUT_MS",
            45000,
            minimum=1000,
        ),

        max_poll_interval_ms=env.integer(
            "KAFKA_MAX_POLL_INTERVAL_MS",
            300000,
            minimum=1000,
        ),
    )

    validate_consumer_groups(config)

    return config


def build_minio_config(
    env: EnvReader,
    runtime: RuntimeEnvironment,
) -> MinioConfig:

    default_endpoint = (
        "minio:9000"
        if runtime == RuntimeEnvironment.DOCKER
        else "localhost:9000"
    )

    endpoint = env.string(
        "MINIO_ENDPOINT",
        default_endpoint,
    )

    bucket = env.string("MINIO_BUCKET")

    validate_minio_endpoint(endpoint)

    validate_bucket_name(bucket)

    return MinioConfig(

        endpoint=endpoint,

        access_key=env.secret(
            "MINIO_ROOT_USER"
        ),

        secret_key=env.secret(
            "MINIO_ROOT_PASSWORD"
        ),

        bucket=bucket,

        secure=env.boolean(
            "MINIO_SECURE",
            False,
        ),

        connect_timeout_seconds=env.floating(
            "MINIO_CONNECT_TIMEOUT_SECONDS",
            3.0,
            minimum=0.1,
        ),

        read_timeout_seconds=env.floating(
            "MINIO_READ_TIMEOUT_SECONDS",
            30.0,
            minimum=0.1,
        ),
    )


def build_clickhouse_config(
    env: EnvReader,
    runtime: RuntimeEnvironment,
) -> ClickHouseConfig:

    is_docker = (
        runtime == RuntimeEnvironment.DOCKER
    )

    return ClickHouseConfig(

        host=env.string(
            "CLICKHOUSE_HOST",
            "clickhouse" if is_docker else "localhost",
        ),

        http_port=env.integer(
            "CLICKHOUSE_HTTP_PORT",
            8123,
            minimum=1,
            maximum=65535,
        ),

        native_port=env.integer(
            "CLICKHOUSE_NATIVE_PORT",
            9000 if is_docker else 9004,
            minimum=1,
            maximum=65535,
        ),

        database=env.string(
            "CLICKHOUSE_DB"
        ),

        username=env.secret(
            "CLICKHOUSE_USER"
        ),

        password=env.secret(
            "CLICKHOUSE_PASSWORD"
        ),

        secure=env.boolean(
            "CLICKHOUSE_SECURE",
            False,
        ),

        connect_timeout_seconds=env.integer(
            "CLICKHOUSE_CONNECT_TIMEOUT_SECONDS",
            10,
            minimum=1,
        ),

        query_timeout_seconds=env.integer(
            "CLICKHOUSE_QUERY_TIMEOUT_SECONDS",
            60,
            minimum=1,
        ),
    )


def build_sqlite_config(
    env: EnvReader,
    project: ProjectConfig,
) -> SQLiteConfig:
    database_path = env.path(
        "SQLITE_DB_PATH",
        project.data_dir / "serving" / "realtime.db",
    )
    schema_path = env.path(
        "SQLITE_SCHEMA_PATH",
        project.root_dir / "sqlite" / "init.sql",
    )

    if database_path == schema_path:
        raise ConfigError("SQLite database and schema paths must differ.")

    if database_path.is_dir() or schema_path.is_dir():
        raise ConfigError("SQLite database and schema paths must be files.")

    return SQLiteConfig(
        database_path=database_path,
        schema_path=schema_path,
        busy_timeout_ms=env.integer(
            "SQLITE_BUSY_TIMEOUT_MS", 5000, minimum=1, maximum=2147483647
        ),
        journal_mode=env.choice(
            "SQLITE_JOURNAL_MODE", "wal", {"wal"}
        ).upper(),
        synchronous=env.choice(
            "SQLITE_SYNCHRONOUS", "full", {"full", "normal"}
        ).upper(),
    )


def build_replay_config(
    env: EnvReader,
) -> ReplayConfig:

    return ReplayConfig(

        speed_multiplier=env.floating(
            "REPLAY_SPEED_MULTIPLIER",
            3600.0,
            minimum=0.000001,
        ),

        max_sleep_seconds=env.floating(
            "REPLAY_MAX_SLEEP_SECONDS",
            5.0,
            minimum=0.0,
        ),

        producer_flush_timeout_seconds=env.floating(
            "PRODUCER_FLUSH_TIMEOUT_SECONDS",
            30.0,
            minimum=0.1,
        ),

        source_timezone=env.string(
            "DATASET_SOURCE_TIMEZONE",
            "America/Sao_Paulo",
        ),
    )


def build_processing_config(
    env: EnvReader,
) -> ProcessingConfig:

    return ProcessingConfig(

        batch_size=env.integer(
            "PROCESSING_BATCH_SIZE",
            1000,
            minimum=1,
        ),

        flush_interval_seconds=env.floating(
            "PROCESSING_FLUSH_INTERVAL_SECONDS",
            5.0,
            minimum=0.1,
        ),

        poll_timeout_seconds=env.floating(
            "PROCESSING_POLL_TIMEOUT_SECONDS",
            1.0,
            minimum=0.1,
        ),

        max_retries=env.integer(
            "PROCESSING_MAX_RETRIES",
            5,
            minimum=0,
        ),

        retry_interval_seconds=env.floating(
            "PROCESSING_RETRY_INTERVAL_SECONDS",
            2.0,
            minimum=0.0,
        ),
    )


def build_logging_config(
    env: EnvReader,
) -> LoggingConfig:

    level = env.choice(
        "LOG_LEVEL",
        "info",
        {
            "debug",
            "info",
            "warning",
            "error",
            "critical",
        },
    )

    return LoggingConfig(
        level=level.upper()
    )


def build_metrics_config(
    env: EnvReader,
    runtime: RuntimeEnvironment,
) -> MetricsConfig:

    is_docker = (
        runtime == RuntimeEnvironment.DOCKER
    )

    config = MetricsConfig(

        enabled=env.boolean(
            "METRICS_ENABLED",
            True,
        ),

        producer_port=env.integer(
            "PRODUCER_METRICS_PORT",
            9101,
            minimum=1,
            maximum=65535,
        ),

        raw_consumer_port=env.integer(
            "RAW_CONSUMER_METRICS_PORT",
            9102,
            minimum=1,
            maximum=65535,
        ),

        analytics_consumer_port=env.integer(
            "ANALYTICS_CONSUMER_METRICS_PORT",
            9103,
            minimum=1,
            maximum=65535,
        ),

        batch_processor_port=env.integer(
            "BATCH_PROCESSOR_METRICS_PORT",
            9104,
            minimum=1,
            maximum=65535,
        ),

        serving_exporter_port=env.integer(
            "SERVING_EXPORTER_METRICS_PORT", 9105, minimum=1, maximum=65535,
        ),

        prometheus_url=env.string(
            "PROMETHEUS_URL",
            (
                "http://prometheus:9090"
                if is_docker
                else "http://localhost:9090"
            ),
        ),

        grafana_url=env.string(
            "GRAFANA_URL",
            (
                "http://grafana:3000"
                if is_docker
                else "http://localhost:3000"
            ),
        ),
    )

    validate_metrics_ports(config)

    return config


# ============================================================
# 18. APPLICATION CONFIGURATION LOADER
# ============================================================

def load_config(
    *,
    require_minio: bool = False,
    require_clickhouse: bool = False,
    require_sqlite: bool = False,
    validate_dataset: bool = False,
    env_file: Path = DEFAULT_ENV_FILE,
    overrides: Mapping[str, str] | None = None,
) -> AppConfig:
    """
    Build application configuration.

    Only requested storage services require credentials.
    No network connections are established here.
    """

    env = load_environment(
        env_file=env_file,
        overrides=overrides,
    )

    project = build_project_config(env)

    runtime = project.runtime

    dataset = DatasetConfig(
        directory=project.raw_data_dir
    )

    if validate_dataset:
        dataset.validate_files()

    return AppConfig(

        project=project,

        kafka=build_kafka_config(
            env,
            runtime,
        ),

        dataset=dataset,

        replay=build_replay_config(env),

        processing=build_processing_config(env),

        logging=build_logging_config(env),

        metrics=build_metrics_config(
            env,
            runtime,
        ),

        minio=(
            build_minio_config(env, runtime)
            if require_minio
            else None
        ),

        sqlite=(
            build_sqlite_config(env, project)
            if require_sqlite
            else None
        ),

        clickhouse=(
            build_clickhouse_config(env, runtime)
            if require_clickhouse
            else None
        ),
    )


@lru_cache(maxsize=16)
def get_config(
    *,
    require_minio: bool = False,
    require_clickhouse: bool = False,
    require_sqlite: bool = False,
    validate_dataset: bool = False,
) -> AppConfig:
    """
    Return cached configuration for the current process.
    """

    return load_config(
        require_minio=require_minio,
        require_clickhouse=require_clickhouse,
        require_sqlite=require_sqlite,
        validate_dataset=validate_dataset,
    )


def reset_config_cache() -> None:
    """
    Clear cached configuration.

    Intended for testing and controlled configuration reloads.
    """

    get_config.cache_clear()


# ============================================================
# 19. SAFE CONFIGURATION SUMMARY
# ============================================================

def config_summary(
    config: AppConfig,
) -> dict[str, object]:
    """
    Return non-sensitive configuration information.

    Credentials are deliberately excluded.
    """

    return {

        "config_version": CONFIG_VERSION,

        "runtime": config.project.runtime.value,

        "project_root": str(
            config.project.root_dir
        ),

        "dataset_directory": str(
            config.dataset.directory
        ),

        "kafka": {

            "bootstrap_servers": (
                config.kafka.bootstrap_servers
            ),

            "topics": (
                config.kafka.topics.all_topics()
            ),

            "partitions": (
                config.kafka.topics.partitions
            ),

            "replication_factor": (
                config.kafka.topics.replication_factor
            ),

            "raw_consumer_group": (
                config.kafka.raw_consumer_group
            ),

            "analytics_consumer_group": (
                config.kafka.analytics_consumer_group
            ),
        },

        "minio": (

            {
                "endpoint": config.minio.endpoint,
                "bucket": config.minio.bucket,
                "secure": config.minio.secure,
            }

            if config.minio is not None
            else "NOT REQUESTED"
        ),

        "clickhouse": (

            {
                "host": config.clickhouse.host,
                "http_port": config.clickhouse.http_port,
                "native_port": config.clickhouse.native_port,
                "database": config.clickhouse.database,
            }

            if config.clickhouse is not None
            else "NOT REQUESTED"
        ),

        "sqlite": (
            {
                "database_path": str(config.sqlite.database_path),
                "schema_path": str(config.sqlite.schema_path),
                "journal_mode": config.sqlite.journal_mode,
                "synchronous": config.sqlite.synchronous,
                "busy_timeout_ms": config.sqlite.busy_timeout_ms,
            }
            if config.sqlite is not None
            else "NOT REQUESTED"
        ),

        "replay": {
            "speed_multiplier": (
                config.replay.speed_multiplier
            ),
            "max_sleep_seconds": (
                config.replay.max_sleep_seconds
            ),
            "source_timezone": (
                config.replay.source_timezone
            ),
        },

        "processing": {
            "batch_size": (
                config.processing.batch_size
            ),
            "flush_interval_seconds": (
                config.processing.flush_interval_seconds
            ),
        },

        "logging_level": config.logging.level,

        "metrics_enabled": config.metrics.enabled,
        "metrics_ports": {
            "producer": config.metrics.producer_port,
            "raw_consumer": config.metrics.raw_consumer_port,
            "analytics_consumer": config.metrics.analytics_consumer_port,
            "batch_exporter": config.metrics.batch_exporter_port,
            "serving_exporter": config.metrics.serving_exporter_port,
        },
    }


# ============================================================
# 20. CONFIGURATION DIAGNOSTICS
# ============================================================

def main() -> None:

    import json
    import sys

    try:

        config = load_config(
            require_minio=True,
            require_clickhouse=True,
            require_sqlite=True,
            validate_dataset=False,
        )

        print(
            json.dumps(
                config_summary(config),
                indent=4,
                ensure_ascii=False,
            )
        )

        print()
        print("Configuration validation: SUCCESS")

    except ConfigError as exc:

        print(
            f"Configuration validation failed: {exc}",
            file=sys.stderr,
        )

        raise SystemExit(1) from None


if __name__ == "__main__":
    main()