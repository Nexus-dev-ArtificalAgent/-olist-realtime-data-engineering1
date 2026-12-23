"""
OLIST REALTIME PROJECT

Module  : SQLite Data Integrity Tests
File    : tests/test_data_integrity.py
Version : 1.1.0
Phase   : 05.1C - SQLite Data Integrity Testing

Target:
    sqlite/init.sql V1.1.0
    src/common/event_schema.py V1.0.0

Testing principles:
    - Real SQLite database operations
    - Independent temporary database per test
    - Actual schema initialization
    - Deterministic event fixtures
    - Exact monetary representation
    - Database constraint validation
    - Atomic transaction validation
    - WAL isolation validation
    - No production database modification
    - No external infrastructure

Run:
    python -m unittest tests.test_data_integrity -v
"""

from __future__ import annotations

import hashlib
import sqlite3
import unittest

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from src.common.event_schema import (
    EventEnvelope,
    EventType,
    create_event,
    canonical_business_content,
)


# ============================================================
# 1. TEST CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SCHEMA_PATH = PROJECT_ROOT / "sqlite" / "init.sql"

EXPECTED_SCHEMA_VERSION = 10100

MINIMUM_SQLITE_VERSION = (3, 37, 0)

MAX_MONEY_CENTS = 99999999999999

CONSUMER_GROUP = "olist-analytics-consumer-v1"

ORDER_ID = "order_001"

CUSTOMER_ID = "customer_001"

CUSTOMER_UNIQUE_ID = "customer_unique_001"

CREATED_AT = "2018-08-01T10:00:00.000000Z"

APPROVED_AT = "2018-08-01T10:01:00.000000Z"

DISPATCHED_AT = "2018-08-02T10:00:00.000000Z"

COMPLETED_AT = "2018-08-05T10:00:00.000000Z"

ESTIMATED_AT = "2018-08-06T00:00:00.000000Z"

PRODUCER_TIME = "2026-12-20T12:00:00.000000Z"

SECOND_PRODUCER_TIME = "2026-12-20T12:01:00.000000Z"

WINDOW_START = int(
    datetime(
        2018, 8, 1, 10, 0,
        tzinfo=timezone.utc,
    ).timestamp()
)


EXPECTED_TABLES = {

    "schema_metadata",
    "processed_events",
    "event_conflicts",
    "orders",
    "order_items",
    "payments",
    "deliveries",
    "metrics_1m",
    "category_metrics_1m",
    "region_metrics_1m",
    "consumer_checkpoints",
    "event_exceptions",
    "customer_identity_map",
}


EXPECTED_VIEWS = {

    "v_metrics_1m",
    "v_metrics_5m",
    "v_order_financials",
    "v_order_lifecycle",
    "v_delivery_performance",
    "v_category_revenue",
    "v_region_revenue",
}


EXPECTED_INDEXES = {

    "idx_processed_events_order_id",
    "idx_processed_events_event_time",
    "idx_processed_events_type_time",

    "idx_event_conflicts_event_id",
    "idx_event_conflicts_status",

    "idx_orders_created_at",
    "idx_orders_customer_id",
    "idx_orders_customer_unique_id",
    "idx_orders_region",
    "idx_orders_placeholder",

    "idx_order_items_product_id",
    "idx_order_items_seller_id",
    "idx_order_items_category",

    "idx_payments_event_time",
    "idx_payments_type",

    "idx_deliveries_dispatched_at",
    "idx_deliveries_completed_at",

    "idx_category_metrics_category_time",
    "idx_region_metrics_region_time",
    "idx_event_exceptions_disposition",
}


# ============================================================
# 2. TEST EVENT FIXTURES
# ============================================================

def identity_payload(
    order_id: str = ORDER_ID,
    customer_id: str = CUSTOMER_ID,
) -> dict:

    return {
        "order_id": order_id,
        "customer_id": customer_id,
    }


def make_order_created(
    order_id: str = ORDER_ID,
) -> EventEnvelope:

    return create_event(

        event_type=EventType.ORDER_CREATED,

        event_time=CREATED_AT,

        producer_time=PRODUCER_TIME,

        payload={

            **identity_payload(order_id),

            "customer_unique_id":
                CUSTOMER_UNIQUE_ID,

            "customer_city":
                "são paulo",

            "customer_state":
                "SP",

            "estimated_delivery_date":
                ESTIMATED_AT,

            "items": [

                {
                    "order_item_id": 1,
                    "product_id": "product_001",
                    "seller_id": "seller_001",
                    "product_category_name":
                        "electronics",
                    "price": "100.00",
                    "freight_value": "10.00",
                },

                {
                    "order_item_id": 2,
                    "product_id": "product_002",
                    "seller_id": "seller_002",
                    "product_category_name":
                        "furniture",
                    "price": "200.00",
                    "freight_value": "20.00",
                },
            ],
        },
    )


def make_order_approved(
    order_id: str = ORDER_ID,
    producer_time: str = PRODUCER_TIME,
) -> EventEnvelope:

    return create_event(

        event_type=EventType.ORDER_APPROVED,

        event_time=APPROVED_AT,

        producer_time=producer_time,

        payload=identity_payload(order_id),
    )


def make_payment(
    sequential: int = 1,
    value: str = "150.00",
    order_id: str = ORDER_ID,
) -> EventEnvelope:

    return create_event(

        event_type=EventType.PAYMENT_RECORDED,

        event_time=APPROVED_AT,

        producer_time=PRODUCER_TIME,

        payload={

            **identity_payload(order_id),

            "payment_sequential":
                sequential,

            "payment_type":
                "credit_card",

            "payment_installments":
                2,

            "payment_value":
                value,

            "timestamp_source":
                "order_approved_at",

            "timestamp_is_proxy":
                True,
        },
    )


def make_delivery_dispatched(
    order_id: str = ORDER_ID,
) -> EventEnvelope:

    return create_event(

        event_type=EventType.DELIVERY_DISPATCHED,

        event_time=DISPATCHED_AT,

        producer_time=PRODUCER_TIME,

        payload=identity_payload(order_id),
    )


def make_delivery_completed(
    order_id: str = ORDER_ID,
    completed_at: str = COMPLETED_AT,
    estimated_at: str | None = ESTIMATED_AT,
) -> EventEnvelope:

    return create_event(

        event_type=EventType.DELIVERY_COMPLETED,

        event_time=completed_at,

        producer_time=PRODUCER_TIME,

        payload={

            **identity_payload(order_id),

            "estimated_delivery_date":
                estimated_at,
        },
    )


def business_hash(
    event: EventEnvelope,
) -> str:

    content = canonical_business_content(event)

    return hashlib.sha256(
        content.encode("utf-8")
    ).hexdigest()


def money_to_cents(
    value: str,
) -> int:

    amount = Decimal(value) * Decimal("100")

    if amount != amount.to_integral_value():
        raise ValueError(
            "Money cannot be represented in centavos."
        )

    return int(amount)


# ============================================================
# 3. BASE DATABASE TEST CASE
# ============================================================

class SQLiteTestCase(unittest.TestCase):

    def setUp(self):

        self.assertGreaterEqual(

            sqlite3.sqlite_version_info,

            MINIMUM_SQLITE_VERSION,
        )

        self.assertTrue(

            SCHEMA_PATH.is_file(),

            f"Schema not found: {SCHEMA_PATH}",
        )

        self.temp_directory = TemporaryDirectory()

        self.addCleanup(
            self.temp_directory.cleanup
        )

        self.db_path = (

            Path(self.temp_directory.name)

            / "test_realtime.db"
        )

        self.connection = sqlite3.connect(

            self.db_path,

            timeout=5.0,
        )

        self.addCleanup(
            self.connection.close
        )

        self.connection.row_factory = sqlite3.Row

        self.schema_sql = SCHEMA_PATH.read_text(
            encoding="utf-8-sig"
        )

        self.connection.executescript(
            self.schema_sql
        )

        self.connection.execute(
            "PRAGMA foreign_keys = ON"
        )

        self.connection.execute(
            "PRAGMA synchronous = FULL"
        )

        self.connection.execute(
            "PRAGMA busy_timeout = 5000"
        )

        self.assertEqual(
            self.scalar("PRAGMA foreign_keys"),
            1,
        )

        self.next_test_offset = 0

    # --------------------------------------------------------
    # Query helpers
    # --------------------------------------------------------

    def execute(
        self,
        sql: str,
        parameters: tuple = (),
    ):

        return self.connection.execute(
            sql,
            parameters,
        )

    def scalar(
        self,
        sql: str,
        parameters: tuple = (),
    ):

        row = self.execute(
            sql,
            parameters,
        ).fetchone()

        if row is None:
            return None

        return row[0]

    def row(
        self,
        sql: str,
        parameters: tuple = (),
    ):

        return self.execute(
            sql,
            parameters,
        ).fetchone()

    def count(
        self,
        table: str,
    ) -> int:

        if table not in EXPECTED_TABLES:
            raise ValueError(
                f"Unexpected table: {table}"
            )

        return self.scalar(
            f"SELECT COUNT(*) FROM {table}"
        )

    def assert_integrity_error(
        self,
        sql: str,
        parameters: tuple = (),
    ):

        # Isolate a rejected SQL statement without
        # discarding previously inserted fixtures.

        self.execute(
            "SAVEPOINT invalid_statement"
        )

        try:

            with self.assertRaises(
                sqlite3.IntegrityError
            ):

                self.execute(
                    sql,
                    parameters,
                )

        finally:

            self.execute(
                "ROLLBACK TO invalid_statement"
            )

            self.execute(
                "RELEASE invalid_statement"
            )

    # --------------------------------------------------------
    # Fixture persistence helpers
    #
    # These helpers prepare database test data.
    # They are NOT the production analytics consumer.
    # --------------------------------------------------------

    def insert_event(
        self,
        event: EventEnvelope,
        *,
        offset: int | None = None,
        partition: int = 0,
    ):

        if offset is None:

            offset = self.next_test_offset

            self.next_test_offset += 1

        data = event.to_dict()

        self.execute(
            """
            INSERT INTO processed_events (
                event_id,
                event_type,
                order_id,
                event_time,
                producer_time,
                schema_version,
                business_content_hash,
                kafka_topic,
                kafka_partition,
                kafka_offset
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event.event_id,
                event.event_type.value,
                event.order_id,
                data["event_time"],
                data["producer_time"],
                event.schema_version,
                business_hash(event),
                event.kafka_topic,
                partition,
                offset,
            ),
        )

        return offset

    def insert_placeholder(
        self,
        order_id: str = ORDER_ID,
        customer_id: str = CUSTOMER_ID,
    ):

        self.execute(
            """
            INSERT INTO orders (
                order_id,
                customer_id
            )
            VALUES (?, ?)

            ON CONFLICT(order_id)
            DO NOTHING
            """,
            (
                order_id,
                customer_id,
            ),
        )

    def insert_order_created(
        self,
        event: EventEnvelope | None = None,
    ) -> EventEnvelope:

        if event is None:
            event = make_order_created()

        self.insert_event(event)

        payload = event.payload

        self.insert_placeholder(
            event.order_id,
            payload["customer_id"],
        )

        self.execute(
            """
            UPDATE orders
            SET
                customer_unique_id = ?,
                customer_city = ?,
                customer_state = ?,
                order_created_at = ?,
                estimated_delivery_at = ?,
                created_event_id = ?,
                has_order_created = 1
            WHERE order_id = ?
            """,
            (
                payload["customer_unique_id"],
                payload["customer_city"],
                payload["customer_state"],
                event.to_dict()["event_time"],
                payload["estimated_delivery_date"],
                event.event_id,
                event.order_id,
            ),
        )

        for item in payload["items"]:

            self.execute(
                """
                INSERT INTO order_items (
                    order_id,
                    order_item_id,
                    product_id,
                    seller_id,
                    product_category_name,
                    price_cents,
                    freight_cents,
                    source_event_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.order_id,
                    item["order_item_id"],
                    item["product_id"],
                    item["seller_id"],
                    item["product_category_name"],
                    money_to_cents(item["price"]),
                    money_to_cents(
                        item["freight_value"]
                    ),
                    event.event_id,
                ),
            )

        return event

    def insert_order_approved(
        self,
        event: EventEnvelope | None = None,
    ) -> EventEnvelope:

        if event is None:
            event = make_order_approved()

        self.insert_event(event)

        self.insert_placeholder(

            event.order_id,

            event.payload["customer_id"],
        )

        self.execute(
            """
            UPDATE orders
            SET
                order_approved_at = ?,
                approved_event_id = ?,
                has_order_approved = 1
            WHERE order_id = ?
            """,
            (
                event.to_dict()["event_time"],
                event.event_id,
                event.order_id,
            ),
        )

        return event

    def insert_payment(
        self,
        event: EventEnvelope | None = None,
    ) -> EventEnvelope:

        if event is None:
            event = make_payment()

        self.insert_event(event)

        payload = event.payload

        self.insert_placeholder(

            event.order_id,

            payload["customer_id"],
        )

        self.execute(
            """
            INSERT INTO payments (
                order_id,
                payment_sequential,
                payment_type,
                payment_installments,
                payment_value_cents,
                payment_event_time,
                timestamp_source,
                timestamp_is_proxy,
                source_event_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event.order_id,
                payload["payment_sequential"],
                payload["payment_type"],
                payload["payment_installments"],
                money_to_cents(
                    payload["payment_value"]
                ),
                event.to_dict()["event_time"],
                payload["timestamp_source"],
                int(payload["timestamp_is_proxy"]),
                event.event_id,
            ),
        )

        return event

    def insert_delivery_dispatched(
        self,
        event: EventEnvelope | None = None,
    ) -> EventEnvelope:

        if event is None:
            event = make_delivery_dispatched()

        self.insert_event(event)

        self.insert_placeholder(

            event.order_id,

            event.payload["customer_id"],
        )

        self.execute(
            """
            INSERT INTO deliveries (
                order_id,
                dispatched_at,
                dispatched_event_id
            )
            VALUES (?, ?, ?)

            ON CONFLICT(order_id)
            DO UPDATE SET
                dispatched_at =
                    excluded.dispatched_at,

                dispatched_event_id =
                    excluded.dispatched_event_id
            """,
            (
                event.order_id,
                event.to_dict()["event_time"],
                event.event_id,
            ),
        )

        return event

    def insert_delivery_completed(
        self,
        event: EventEnvelope | None = None,
    ) -> EventEnvelope:

        if event is None:
            event = make_delivery_completed()

        self.insert_event(event)

        self.insert_placeholder(

            event.order_id,

            event.payload["customer_id"],
        )

        self.execute(
            """
            INSERT INTO deliveries (
                order_id,
                completed_at,
                estimated_delivery_at,
                completed_event_id
            )
            VALUES (?, ?, ?, ?)

            ON CONFLICT(order_id)
            DO UPDATE SET
                completed_at =
                    excluded.completed_at,

                estimated_delivery_at =
                    excluded.estimated_delivery_at,

                completed_event_id =
                    excluded.completed_event_id
            """,
            (
                event.order_id,
                event.to_dict()["event_time"],
                event.payload[
                    "estimated_delivery_date"
                ],
                event.event_id,
            ),
        )

        return event

    def insert_metrics(
        self,
        window_start: int = WINDOW_START,
        *,
        order_count: int = 1,
        approved_count: int = 0,
        item_count: int = 2,
        payment_count: int = 0,
        completed_count: int = 0,
        estimate_count: int = 0,
        late_count: int = 0,
        gmv_cents: int = 30000,
        freight_cents: int = 3000,
        payment_cents: int = 0,
    ):

        self.execute(
            """
            INSERT INTO metrics_1m (
                window_start,
                order_created_count,
                order_approved_count,
                order_item_count,
                payment_record_count,
                delivery_completed_count,
                delivery_with_estimate_count,
                late_delivery_count,
                gmv_cents,
                freight_cents,
                payment_total_cents
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                window_start,
                order_count,
                approved_count,
                item_count,
                payment_count,
                completed_count,
                estimate_count,
                late_count,
                gmv_cents,
                freight_cents,
                payment_cents,
            ),
        )

    def insert_checkpoint(
        self,
        event: EventEnvelope,
        next_offset: int = 1,
        partition: int = 0,
    ):

        self.execute(
            """
            INSERT INTO consumer_checkpoints (
                consumer_group,
                kafka_topic,
                kafka_partition,
                next_offset,
                last_event_id,
                max_event_time
            )
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                CONSUMER_GROUP,
                event.kafka_topic,
                partition,
                next_offset,
                event.event_id,
                event.to_dict()["event_time"],
            ),
        )

    def insert_conflict(
        self,
        existing: EventEnvelope,
        incoming: EventEnvelope,
        offset: int = 100,
    ):

        self.execute(
            """
            INSERT INTO event_conflicts (
                event_id,
                existing_content_hash,
                incoming_content_hash,
                incoming_event_json,
                kafka_topic,
                kafka_partition,
                kafka_offset,
                conflict_reason
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                existing.event_id,
                business_hash(existing),
                business_hash(incoming),
                incoming.to_json(),
                incoming.kafka_topic,
                0,
                offset,
                "business_content_mismatch",
            ),
        )


# ============================================================
# 4. DI-01 - SCHEMA INVENTORY
# ============================================================

class TestSchemaInventory(SQLiteTestCase):

    def test_exact_tables(self):

        rows = self.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'table'
              AND name NOT LIKE 'sqlite_%'
            """
        ).fetchall()

        self.assertEqual(

            {row[0] for row in rows},

            EXPECTED_TABLES,
        )

    def test_exact_views(self):

        rows = self.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'view'
            """
        ).fetchall()

        self.assertEqual(

            {row[0] for row in rows},

            EXPECTED_VIEWS,
        )

    def test_required_indexes(self):

        rows = self.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'index'
              AND name NOT LIKE 'sqlite_%'
            """
        ).fetchall()

        actual = {
            row[0] for row in rows
        }

        self.assertTrue(
            EXPECTED_INDEXES.issubset(actual)
        )

    def test_all_tables_are_strict(self):

        rows = self.execute(
            "PRAGMA table_list"
        ).fetchall()

        strict_tables = {

            row["name"]

            for row in rows

            if row["type"] == "table"
            and row["strict"] == 1
        }

        self.assertTrue(

            EXPECTED_TABLES.issubset(
                strict_tables
            ),
        )

    def test_database_integrity(self):

        self.assertEqual(

            self.scalar(
                "PRAGMA integrity_check"
            ),

            "ok",
        )

    def test_foreign_key_integrity(self):

        self.assertEqual(

            self.execute(
                "PRAGMA foreign_key_check"
            ).fetchall(),

            [],
        )

    def test_all_views_are_queryable(self):

        for view in EXPECTED_VIEWS:

            with self.subTest(view=view):

                self.execute(
                    f"SELECT * FROM {view} LIMIT 1"
                ).fetchall()

    def test_schema_reinitialization(self):

        self.insert_placeholder()

        self.connection.commit()

        self.connection.executescript(
            self.schema_sql
        )

        self.assertEqual(
            self.count("orders"),
            1,
        )

        self.assertEqual(

            self.scalar("PRAGMA user_version"),

            EXPECTED_SCHEMA_VERSION,
        )


# ============================================================
# 5. DI-02 - SCHEMA METADATA
# ============================================================

class TestSchemaMetadata(SQLiteTestCase):

    def test_database_version(self):

        self.assertEqual(

            self.scalar("PRAGMA user_version"),

            EXPECTED_SCHEMA_VERSION,
        )

    def test_metadata_values(self):

        rows = self.execute(
            """
            SELECT
                metadata_key,
                metadata_value
            FROM schema_metadata
            """
        ).fetchall()

        actual = dict(rows)

        expected = {

            "schema_version": "1.1.0",

            "database_role":
                "speed_serving_store",

            "event_schema_version":
                "1.0.0",

            "monetary_unit":
                "centavos",

            "currency":
                "BRL",

            "timestamp_standard":
                "UTC",

            "aggregation_granularity_seconds":
                "60",
        }

        self.assertEqual(actual, expected)

    def test_metadata_primary_key(self):

        self.assert_integrity_error(
            """
            INSERT INTO schema_metadata (
                metadata_key,
                metadata_value
            )
            VALUES ('schema_version', 'invalid')
            """
        )

    def test_metadata_not_null(self):

        self.assert_integrity_error(
            """
            INSERT INTO schema_metadata (
                metadata_key,
                metadata_value
            )
            VALUES ('test_key', NULL)
            """
        )


# ============================================================
# 6. DI-03 - STRICT TYPE ENFORCEMENT
# ============================================================

class TestStrictTypes(SQLiteTestCase):

    def test_non_numeric_integer_rejected(self):

        self.assert_integrity_error(
            """
            INSERT INTO metrics_1m (
                window_start,
                gmv_cents
            )
            VALUES (?, ?)
            """,
            (
                WINDOW_START,
                "invalid",
            ),
        )

    def test_fractional_integer_rejected(self):

        self.assert_integrity_error(
            """
            INSERT INTO metrics_1m (
                window_start,
                gmv_cents
            )
            VALUES (?, ?)
            """,
            (
                WINDOW_START,
                100.25,
            ),
        )

    def test_blob_in_text_rejected(self):

        self.assert_integrity_error(
            """
            INSERT INTO orders (
                order_id,
                customer_id
            )
            VALUES (?, ?)
            """,
            (
                b"binary-order-id",
                CUSTOMER_ID,
            ),
        )

    def test_integer_money_storage_type(self):

        self.insert_metrics(
            gmv_cents=15025
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT typeof(gmv_cents)
                FROM metrics_1m
                """
            ),

            "integer",
        )

    def test_lossless_numeric_coercion(self):

        # SQLite STRICT still permits lossless
        # conversion of compatible values.

        self.execute(
            """
            INSERT INTO metrics_1m (
                window_start,
                gmv_cents
            )
            VALUES (?, ?)
            """,
            (
                WINDOW_START,
                "15025",
            ),
        )

        row = self.row(
            """
            SELECT
                gmv_cents,
                typeof(gmv_cents) AS storage_type
            FROM metrics_1m
            """
        )

        self.assertEqual(
            row["gmv_cents"],
            15025,
        )

        self.assertEqual(
            row["storage_type"],
            "integer",
        )


# ============================================================
# 7. DI-04 - PRIMARY KEY CONSTRAINTS
# ============================================================

class TestPrimaryKeys(SQLiteTestCase):

    def test_duplicate_order_rejected(self):

        self.insert_placeholder()

        self.assert_integrity_error(
            """
            INSERT INTO orders (
                order_id,
                customer_id
            )
            VALUES (?, ?)
            """,
            (
                ORDER_ID,
                CUSTOMER_ID,
            ),
        )

    def test_duplicate_order_item_rejected(self):

        self.insert_order_created()

        self.assert_integrity_error(
            """
            INSERT INTO order_items
            SELECT *
            FROM order_items
            WHERE order_id = ?
              AND order_item_id = 1
            """,
            (ORDER_ID,),
        )

    def test_duplicate_payment_rejected(self):

        self.insert_payment()

        self.assert_integrity_error(
            """
            INSERT INTO payments
            SELECT *
            FROM payments
            WHERE order_id = ?
              AND payment_sequential = 1
            """,
            (ORDER_ID,),
        )

    def test_duplicate_delivery_rejected(self):

        self.insert_delivery_completed()

        self.assert_integrity_error(
            """
            INSERT INTO deliveries
            SELECT *
            FROM deliveries
            WHERE order_id = ?
            """,
            (ORDER_ID,),
        )

    def test_duplicate_metric_window_rejected(self):

        self.insert_metrics()

        self.assert_integrity_error(
            """
            INSERT INTO metrics_1m (
                window_start
            )
            VALUES (?)
            """,
            (WINDOW_START,),
        )


# ============================================================
# 8. DI-05 - FOREIGN KEY CONSTRAINTS
# ============================================================

class TestForeignKeys(SQLiteTestCase):

    def test_orphan_order_item_rejected(self):

        event = make_order_created()

        self.insert_event(event)

        self.assert_integrity_error(
            """
            INSERT INTO order_items (
                order_id,
                order_item_id,
                product_id,
                seller_id,
                price_cents,
                freight_cents,
                source_event_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ORDER_ID,
                1,
                "product_001",
                "seller_001",
                10000,
                1000,
                event.event_id,
            ),
        )

    def test_orphan_payment_rejected(self):

        event = make_payment()

        self.insert_event(event)

        self.assert_integrity_error(
            """
            INSERT INTO payments (
                order_id,
                payment_sequential,
                payment_type,
                payment_installments,
                payment_value_cents,
                payment_event_time,
                source_event_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ORDER_ID,
                1,
                "credit_card",
                2,
                15000,
                APPROVED_AT,
                event.event_id,
            ),
        )

    def test_orphan_delivery_rejected(self):

        event = make_delivery_completed()

        self.insert_event(event)

        self.assert_integrity_error(
            """
            INSERT INTO deliveries (
                order_id,
                completed_at,
                completed_event_id
            )
            VALUES (?, ?, ?)
            """,
            (
                ORDER_ID,
                COMPLETED_AT,
                event.event_id,
            ),
        )

    def test_missing_source_event_rejected(self):

        self.insert_placeholder()

        self.assert_integrity_error(
            """
            INSERT INTO order_items (
                order_id,
                order_item_id,
                product_id,
                seller_id,
                price_cents,
                freight_cents,
                source_event_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ORDER_ID,
                1,
                "product_001",
                "seller_001",
                10000,
                1000,
                "missing-event",
            ),
        )

    def test_referenced_order_cannot_be_deleted(self):

        self.insert_order_created()

        self.assert_integrity_error(
            """
            DELETE FROM orders
            WHERE order_id = ?
            """,
            (ORDER_ID,),
        )

    def test_referenced_event_cannot_be_deleted(self):

        event = self.insert_order_created()

        self.assert_integrity_error(
            """
            DELETE FROM processed_events
            WHERE event_id = ?
            """,
            (event.event_id,),
        )

    def test_orphan_category_metric_rejected(self):

        self.assert_integrity_error(
            """
            INSERT INTO category_metrics_1m (
                window_start,
                category_key
            )
            VALUES (?, ?)
            """,
            (
                WINDOW_START,
                "electronics",
            ),
        )

    def test_orphan_region_metric_rejected(self):

        self.assert_integrity_error(
            """
            INSERT INTO region_metrics_1m (
                window_start,
                customer_state,
                customer_city
            )
            VALUES (?, ?, ?)
            """,
            (
                WINDOW_START,
                "SP",
                "são paulo",
            ),
        )


# ============================================================
# 9. DI-06 - EVENT DEDUPLICATION
# ============================================================

class TestEventDeduplication(SQLiteTestCase):

    def test_valid_event_insert(self):

        event = make_order_approved()

        self.insert_event(event)

        self.assertEqual(
            self.count("processed_events"),
            1,
        )

    def test_duplicate_event_id_rejected(self):

        event = make_order_approved()

        self.insert_event(
            event,
            offset=1,
        )

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_event(
                event,
                offset=2,
            )

        self.assertEqual(
            self.count("processed_events"),
            1,
        )

    def test_replayed_event_has_same_hash(self):

        first = make_order_approved()

        replay = make_order_approved(
            producer_time=SECOND_PRODUCER_TIME
        )

        self.assertEqual(
            first.event_id,
            replay.event_id,
        )

        self.assertEqual(
            business_hash(first),
            business_hash(replay),
        )

        self.insert_event(first)

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_event(replay)

    def test_duplicate_kafka_coordinates_rejected(self):

        first = make_order_approved(
            order_id="order_001"
        )

        second = make_order_approved(
            order_id="order_002"
        )

        self.insert_event(
            first,
            offset=10,
            partition=0,
        )

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_event(
                second,
                offset=10,
                partition=0,
            )

    def test_same_offset_different_partition_allowed(self):

        self.insert_event(

            make_order_approved("order_001"),

            offset=10,

            partition=0,
        )

        self.insert_event(

            make_order_approved("order_002"),

            offset=10,

            partition=1,
        )

        self.assertEqual(
            self.count("processed_events"),
            2,
        )

    def test_same_offset_different_topic_allowed(self):

        self.insert_event(
            make_order_approved(),
            offset=10,
        )

        self.insert_event(
            make_payment(),
            offset=10,
        )

        self.assertEqual(
            self.count("processed_events"),
            2,
        )

    def test_invalid_hash_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        for value in [
            "invalid",
            "g" * 64,
            "A" * 64,
        ]:

            with self.subTest(value=value):

                self.assert_integrity_error(
                    """
                    UPDATE processed_events
                    SET business_content_hash = ?
                    WHERE event_id = ?
                    """,
                    (
                        value,
                        event.event_id,
                    ),
                )

    def test_wrong_topic_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        self.assert_integrity_error(
            """
            UPDATE processed_events
            SET kafka_topic = 'payment-events'
            WHERE event_id = ?
            """,
            (event.event_id,),
        )

    def test_invalid_event_type_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        self.assert_integrity_error(
            """
            UPDATE processed_events
            SET event_type = 'unknown.event'
            WHERE event_id = ?
            """,
            (event.event_id,),
        )

    def test_negative_kafka_coordinates_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        for column in [
            "kafka_partition",
            "kafka_offset",
        ]:

            with self.subTest(column=column):

                self.assert_integrity_error(
                    f"""
                    UPDATE processed_events
                    SET {column} = -1
                    WHERE event_id = ?
                    """,
                    (event.event_id,),
                )


# ============================================================
# 10. DI-07 - EVENT CONFLICT STORAGE
# ============================================================

class TestEventConflicts(SQLiteTestCase):

    def test_valid_conflict_storage(self):

        existing = make_payment(
            value="150.00"
        )

        incoming = make_payment(
            value="200.00"
        )

        self.assertEqual(
            existing.event_id,
            incoming.event_id,
        )

        self.assertNotEqual(
            business_hash(existing),
            business_hash(incoming),
        )

        self.insert_event(existing)

        self.insert_conflict(
            existing,
            incoming,
        )

        self.assertEqual(
            self.count("event_conflicts"),
            1,
        )

    def test_equal_hash_conflict_rejected(self):

        event = make_payment()

        self.insert_event(event)

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_conflict(
                event,
                event,
            )

    def test_conflict_default_status(self):

        existing = make_payment(
            value="150.00"
        )

        incoming = make_payment(
            value="200.00"
        )

        self.insert_event(existing)

        self.insert_conflict(
            existing,
            incoming,
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT resolution_status
                FROM event_conflicts
                """
            ),

            "unresolved",
        )

    def test_invalid_resolution_status_rejected(self):

        existing = make_payment()

        incoming = make_payment(
            value="200.00"
        )

        self.insert_event(existing)

        self.insert_conflict(
            existing,
            incoming,
        )

        self.assert_integrity_error(
            """
            UPDATE event_conflicts
            SET resolution_status = 'invalid'
            """
        )

    def test_resolved_conflict_requires_timestamp(self):

        existing = make_payment()

        incoming = make_payment(
            value="200.00"
        )

        self.insert_event(existing)

        self.insert_conflict(
            existing,
            incoming,
        )

        self.assert_integrity_error(
            """
            UPDATE event_conflicts
            SET resolution_status = 'resolved'
            """
        )

    def test_conflict_resolution_allowed(self):

        existing = make_payment()

        incoming = make_payment(
            value="200.00"
        )

        self.insert_event(existing)

        self.insert_conflict(
            existing,
            incoming,
        )

        self.execute(
            """
            UPDATE event_conflicts
            SET
                resolution_status = 'ignored',
                resolved_at = ?,
                resolution_note = ?
            """,
            (
                PRODUCER_TIME,
                "Test resolution",
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT resolution_status
                FROM event_conflicts
                """
            ),

            "ignored",
        )

    def test_duplicate_conflict_coordinates_rejected(self):

        existing = make_payment()

        incoming = make_payment(
            value="200.00"
        )

        self.insert_event(existing)

        self.insert_conflict(
            existing,
            incoming,
            offset=100,
        )

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_conflict(
                existing,
                incoming,
                offset=100,
            )

    def test_conflict_preserves_original_payment(self):

        existing = self.insert_payment(

            make_payment(
                value="150.00"
            ),
        )

        incoming = make_payment(
            value="200.00"
        )

        self.insert_conflict(
            existing,
            incoming,
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT payment_value_cents
                FROM payments
                """
            ),

            15000,
        )

        self.assertEqual(
            self.count("payments"),
            1,
        )


# ============================================================
# 11. DI-08 - MONETARY INTEGRITY
# ============================================================

class TestMonetaryIntegrity(SQLiteTestCase):

    def test_exact_centavos_conversion(self):

        cases = {

            "0.00": 0,

            "0.01": 1,

            "100.00": 10000,

            "150.25": 15025,

            "999999999999.99":
                MAX_MONEY_CENTS,
        }

        for value, expected in cases.items():

            with self.subTest(value=value):

                self.assertEqual(

                    money_to_cents(value),

                    expected,
                )

    def test_negative_item_price_rejected(self):

        self.insert_order_created()

        self.assert_integrity_error(
            """
            UPDATE order_items
            SET price_cents = -1
            """
        )

    def test_negative_freight_rejected(self):

        self.insert_order_created()

        self.assert_integrity_error(
            """
            UPDATE order_items
            SET freight_cents = -1
            """
        )

    def test_negative_payment_rejected(self):

        self.insert_payment()

        self.assert_integrity_error(
            """
            UPDATE payments
            SET payment_value_cents = -1
            """
        )

    def test_maximum_item_price_allowed(self):

        self.insert_order_created()

        self.execute(
            """
            UPDATE order_items
            SET price_cents = ?
            WHERE order_item_id = 1
            """,
            (MAX_MONEY_CENTS,),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT price_cents
                FROM order_items
                WHERE order_item_id = 1
                """
            ),

            MAX_MONEY_CENTS,
        )

    def test_item_price_above_maximum_rejected(self):

        self.insert_order_created()

        self.assert_integrity_error(
            """
            UPDATE order_items
            SET price_cents = ?
            """,
            (MAX_MONEY_CENTS + 1,),
        )

    def test_payment_above_maximum_rejected(self):

        self.insert_payment()

        self.assert_integrity_error(
            """
            UPDATE payments
            SET payment_value_cents = ?
            """,
            (MAX_MONEY_CENTS + 1,),
        )

    def test_zero_payment_allowed(self):

        self.insert_payment(

            make_payment(
                value="0.00"
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT payment_value_cents
                FROM payments
                """
            ),

            0,
        )

    def test_exact_integer_sum(self):

        self.insert_payment(

            make_payment(
                sequential=1,
                value="0.10",
            ),
        )

        self.insert_payment(

            make_payment(
                sequential=2,
                value="0.20",
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT SUM(payment_value_cents)
                FROM payments
                """
            ),

            30,
        )

    def test_negative_aggregate_money_rejected(self):

        self.insert_metrics()

        for column in [

            "gmv_cents",
            "freight_cents",
            "payment_total_cents",
        ]:

            with self.subTest(column=column):

                self.assert_integrity_error(
                    f"""
                    UPDATE metrics_1m
                    SET {column} = -1
                    """
                )

    def test_payment_proxy_constraints(self):

        self.insert_payment()

        self.assert_integrity_error(
            """
            UPDATE payments
            SET timestamp_is_proxy = 0
            """
        )

        self.assert_integrity_error(
            """
            UPDATE payments
            SET timestamp_source = 'unknown'
            """
        )

    def test_payment_sequence_constraints(self):

        self.insert_payment()

        self.assert_integrity_error(
            """
            UPDATE payments
            SET payment_sequential = 0
            """
        )

    def test_negative_installments_rejected(self):

        self.insert_payment()

        self.assert_integrity_error(
            """
            UPDATE payments
            SET payment_installments = -1
            """
        )


# ============================================================
# 12. DI-09 - OUT-OF-ORDER EVENT SUPPORT
# ============================================================

class TestOutOfOrderEvents(SQLiteTestCase):

    def test_placeholder_order_allowed(self):

        self.insert_placeholder()

        row = self.row(
            """
            SELECT *
            FROM orders
            WHERE order_id = ?
            """,
            (ORDER_ID,),
        )

        self.assertEqual(
            row["has_order_created"],
            0,
        )

        self.assertIsNone(
            row["order_created_at"]
        )

        self.assertIsNone(
            row["customer_state"]
        )

    def test_payment_before_order_created(self):

        self.insert_payment()

        self.assertEqual(
            self.count("orders"),
            1,
        )

        self.assertEqual(
            self.count("payments"),
            1,
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT has_order_created
                FROM orders
                """
            ),

            0,
        )

    def test_delivery_before_order_created(self):

        self.insert_delivery_completed()

        self.assertEqual(
            self.count("orders"),
            1,
        )

        self.assertEqual(
            self.count("deliveries"),
            1,
        )

    def test_approval_before_order_created(self):

        self.insert_order_approved()

        row = self.row(
            "SELECT * FROM orders"
        )

        self.assertEqual(
            row["has_order_created"],
            0,
        )

        self.assertEqual(
            row["has_order_approved"],
            1,
        )

    def test_placeholder_enrichment(self):

        self.insert_payment()

        self.insert_order_created()

        row = self.row(
            "SELECT * FROM orders"
        )

        self.assertEqual(
            self.count("orders"),
            1,
        )

        self.assertEqual(
            self.count("payments"),
            1,
        )

        self.assertEqual(
            row["has_order_created"],
            1,
        )

        self.assertEqual(
            row["customer_state"],
            "SP",
        )

    def test_completion_before_dispatch(self):

        self.insert_delivery_completed()

        self.insert_delivery_dispatched()

        row = self.row(
            "SELECT * FROM deliveries"
        )

        self.assertEqual(
            self.count("deliveries"),
            1,
        )

        self.assertEqual(
            row["dispatched_at"],
            DISPATCHED_AT,
        )

        self.assertEqual(
            row["completed_at"],
            COMPLETED_AT,
        )

    def test_full_out_of_order_sequence(self):

        self.insert_payment()

        self.insert_delivery_completed()

        self.insert_order_created()

        self.insert_delivery_dispatched()

        self.insert_order_approved()

        self.assertEqual(
            self.count("orders"),
            1,
        )

        self.assertEqual(
            self.count("order_items"),
            2,
        )

        self.assertEqual(
            self.count("payments"),
            1,
        )

        self.assertEqual(
            self.count("deliveries"),
            1,
        )

        self.assertEqual(
            self.count("processed_events"),
            5,
        )

        row = self.row(
            """
            SELECT *
            FROM v_order_lifecycle
            """
        )

        self.assertEqual(

            row["observed_lifecycle_state"],

            "delivery_completed",
        )

        self.assertEqual(
            row["is_partial_order"],
            0,
        )

        self.assertEqual(

            self.execute(
                "PRAGMA foreign_key_check"
            ).fetchall(),

            [],
        )

    def test_inconsistent_created_flag_rejected(self):

        self.insert_placeholder()

        self.assert_integrity_error(
            """
            UPDATE orders
            SET has_order_created = 1
            """
        )

    def test_inconsistent_approved_flag_rejected(self):

        self.insert_placeholder()

        self.assert_integrity_error(
            """
            UPDATE orders
            SET has_order_approved = 1
            """
        )

    def test_invalid_customer_state_rejected(self):

        self.insert_order_created()

        for value in [
            "sp",
            "S",
            "123",
        ]:

            with self.subTest(value=value):

                self.assert_integrity_error(
                    """
                    UPDATE orders
                    SET customer_state = ?
                    """,
                    (value,),
                )

    def test_partial_lifecycle_state(self):

        self.insert_payment()

        self.assertEqual(

            self.scalar(
                """
                SELECT observed_lifecycle_state
                FROM v_order_lifecycle
                """
            ),

            "partial_observation",
        )


# ============================================================
# 13. DI-10 - ATOMIC TRANSACTIONS
# ============================================================

class TestAtomicTransactions(SQLiteTestCase):

    def test_successful_transaction_commit(self):

        self.execute(
            "BEGIN IMMEDIATE"
        )

        event = self.insert_order_created()

        self.insert_metrics()

        self.insert_checkpoint(event)

        self.connection.commit()

        self.assertEqual(
            self.count("processed_events"),
            1,
        )

        self.assertEqual(
            self.count("orders"),
            1,
        )

        self.assertEqual(
            self.count("order_items"),
            2,
        )

        self.assertEqual(
            self.count("metrics_1m"),
            1,
        )

        self.assertEqual(
            self.count("consumer_checkpoints"),
            1,
        )

    def test_transaction_rollback(self):

        self.execute(
            "BEGIN IMMEDIATE"
        )

        event = self.insert_order_created()

        self.insert_metrics()

        self.insert_checkpoint(event)

        self.connection.rollback()

        for table in [

            "processed_events",
            "orders",
            "order_items",
            "metrics_1m",
            "consumer_checkpoints",
        ]:

            with self.subTest(table=table):

                self.assertEqual(
                    self.count(table),
                    0,
                )

    def test_constraint_failure_rolls_back_all_changes(self):

        self.execute(
            "BEGIN IMMEDIATE"
        )

        try:

            self.insert_order_created()

            self.insert_metrics()

            self.execute(
                """
                UPDATE metrics_1m
                SET gmv_cents = -1
                """
            )

        except sqlite3.IntegrityError:

            self.connection.rollback()

        else:

            self.fail(
                "Invalid aggregate was accepted."
            )

        self.assertEqual(
            self.count("processed_events"),
            0,
        )

        self.assertEqual(
            self.count("orders"),
            0,
        )

        self.assertEqual(
            self.count("order_items"),
            0,
        )

        self.assertEqual(
            self.count("metrics_1m"),
            0,
        )

    def test_rollback_preserves_prior_committed_data(self):

        self.insert_order_created()

        self.connection.commit()

        self.execute(
            "BEGIN IMMEDIATE"
        )

        self.insert_payment()

        self.connection.rollback()

        self.assertEqual(
            self.count("orders"),
            1,
        )

        self.assertEqual(
            self.count("order_items"),
            2,
        )

        self.assertEqual(
            self.count("payments"),
            0,
        )

        self.assertEqual(
            self.count("processed_events"),
            1,
        )

    def test_committed_data_survives_reconnection(self):

        self.insert_order_created()

        self.connection.commit()

        reader = sqlite3.connect(
            self.db_path
        )

        try:

            count = reader.execute(
                """
                SELECT COUNT(*)
                FROM orders
                """
            ).fetchone()[0]

            self.assertEqual(
                count,
                1,
            )

        finally:

            reader.close()

    def test_uncommitted_event_can_be_retried(self):

        event = make_order_created()

        self.insert_order_created(event)

        self.connection.rollback()

        self.insert_order_created(event)

        self.connection.commit()

        self.assertEqual(
            self.count("processed_events"),
            1,
        )

        self.assertEqual(
            self.count("orders"),
            1,
        )

        self.assertEqual(
            self.count("order_items"),
            2,
        )


# ============================================================
# 14. DI-11 - FINANCIAL ACCURACY
# ============================================================

class TestFinancialAccuracy(SQLiteTestCase):

    def setUp(self):

        super().setUp()

        self.insert_order_created()

        self.insert_payment(

            make_payment(
                sequential=1,
                value="150.00",
            ),
        )

        self.insert_payment(

            make_payment(
                sequential=2,
                value="180.00",
            ),
        )

    def test_order_item_count(self):

        self.assertEqual(

            self.scalar(
                """
                SELECT order_item_count
                FROM v_order_financials
                """
            ),

            2,
        )

    def test_payment_record_count(self):

        self.assertEqual(

            self.scalar(
                """
                SELECT payment_record_count
                FROM v_order_financials
                """
            ),

            2,
        )

    def test_gmv_accuracy(self):

        self.assertEqual(

            self.scalar(
                """
                SELECT gmv_cents
                FROM v_order_financials
                """
            ),

            30000,
        )

    def test_freight_accuracy(self):

        self.assertEqual(

            self.scalar(
                """
                SELECT freight_cents
                FROM v_order_financials
                """
            ),

            3000,
        )

    def test_order_value_accuracy(self):

        self.assertEqual(

            self.scalar(
                """
                SELECT order_value_cents
                FROM v_order_financials
                """
            ),

            33000,
        )

    def test_payment_total_accuracy(self):

        self.assertEqual(

            self.scalar(
                """
                SELECT payment_total_cents
                FROM v_order_financials
                """
            ),

            33000,
        )

    def test_many_to_many_inflation_prevented(self):

        naive_gmv = self.scalar(
            """
            SELECT SUM(i.price_cents)
            FROM order_items AS i

            INNER JOIN payments AS p
                ON i.order_id = p.order_id
            """
        )

        correct_gmv = self.scalar(
            """
            SELECT gmv_cents
            FROM v_order_financials
            """
        )

        self.assertEqual(
            naive_gmv,
            60000,
        )

        self.assertEqual(
            correct_gmv,
            30000,
        )

    def test_financial_view_one_row_per_order(self):

        self.assertEqual(

            self.scalar(
                """
                SELECT COUNT(*)
                FROM v_order_financials
                """
            ),

            1,
        )

    def test_payment_coverage_indicator(self):

        self.assertEqual(

            self.scalar(
                """
                SELECT has_payment_record
                FROM v_order_financials
                """
            ),

            1,
        )

    def test_order_without_payment(self):

        self.insert_order_created(

            make_order_created(
                order_id="order_002"
            ),
        )

        row = self.row(
            """
            SELECT *
            FROM v_order_financials
            WHERE order_id = 'order_002'
            """
        )

        self.assertEqual(
            row["payment_record_count"],
            0,
        )

        self.assertEqual(
            row["payment_total_cents"],
            0,
        )

        self.assertEqual(
            row["has_payment_record"],
            0,
        )


# ============================================================
# 15. DI-12 - AGGREGATE ACCURACY
# ============================================================

class TestAggregateAccuracy(SQLiteTestCase):

    def test_one_minute_metrics(self):

        self.insert_metrics()

        row = self.row(
            """
            SELECT *
            FROM v_metrics_1m
            """
        )

        self.assertEqual(
            row["order_created_count"],
            1,
        )

        self.assertEqual(
            row["gmv_cents"],
            30000,
        )

        self.assertEqual(
            row["order_value_cents"],
            33000,
        )

        self.assertEqual(
            row["aov_cents"],
            30000,
        )

    def test_window_alignment_rejected(self):

        self.assert_integrity_error(
            """
            INSERT INTO metrics_1m (
                window_start
            )
            VALUES (?)
            """,
            (WINDOW_START + 1,),
        )

    def test_negative_window_rejected(self):

        self.assert_integrity_error(
            """
            INSERT INTO metrics_1m (
                window_start
            )
            VALUES (-60)
            """
        )

    def test_negative_event_count_rejected(self):

        self.insert_metrics()

        for column in [

            "order_created_count",
            "order_approved_count",
            "order_item_count",
            "payment_record_count",
            "delivery_dispatched_count",
            "delivery_completed_count",
        ]:

            with self.subTest(column=column):

                self.assert_integrity_error(
                    f"""
                    UPDATE metrics_1m
                    SET {column} = -1
                    """
                )

    def test_five_minute_aggregation(self):

        for minute in range(5):

            self.insert_metrics(

                window_start=(
                    WINDOW_START + minute * 60
                ),

                order_count=1,

                gmv_cents=10000,

                freight_cents=1000,
            )

        row = self.row(
            """
            SELECT *
            FROM v_metrics_5m
            """
        )

        self.assertEqual(
            row["window_start"],
            WINDOW_START,
        )

        self.assertEqual(
            row["order_created_count"],
            5,
        )

        self.assertEqual(
            row["gmv_cents"],
            50000,
        )

        self.assertEqual(
            row["freight_cents"],
            5000,
        )

    def test_five_minute_window_boundary(self):

        self.insert_metrics(
            WINDOW_START + 240
        )

        self.insert_metrics(
            WINDOW_START + 300
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT COUNT(*)
                FROM v_metrics_5m
                """
            ),

            2,
        )

    def test_five_minute_weighted_aov(self):

        self.insert_metrics(

            WINDOW_START,

            order_count=1,

            gmv_cents=10000,
        )

        self.insert_metrics(

            WINDOW_START + 60,

            order_count=3,

            gmv_cents=60000,
        )

        self.assertAlmostEqual(

            self.scalar(
                """
                SELECT aov_cents
                FROM v_metrics_5m
                """
            ),

            17500.0,
        )

    def test_aov_zero_denominator(self):

        self.insert_metrics(

            order_count=0,

            item_count=0,

            gmv_cents=0,

            freight_cents=0,
        )

        self.assertIsNone(

            self.scalar(
                """
                SELECT aov_cents
                FROM v_metrics_1m
                """
            ),
        )

    def test_late_delivery_rate(self):

        self.insert_metrics(

            completed_count=10,

            estimate_count=8,

            late_count=2,
        )

        self.assertAlmostEqual(

            self.scalar(
                """
                SELECT late_delivery_rate
                FROM v_metrics_1m
                """
            ),

            0.25,
        )

    def test_late_rate_zero_denominator(self):

        self.insert_metrics()

        self.assertIsNone(

            self.scalar(
                """
                SELECT late_delivery_rate
                FROM v_metrics_1m
                """
            ),
        )

    def test_invalid_delivery_estimate_count_rejected(self):

        self.insert_metrics(
            completed_count=2
        )

        self.assert_integrity_error(
            """
            UPDATE metrics_1m
            SET delivery_with_estimate_count = 3
            """
        )

    def test_invalid_late_count_rejected(self):

        self.insert_metrics(

            completed_count=2,

            estimate_count=1,
        )

        self.assert_integrity_error(
            """
            UPDATE metrics_1m
            SET late_delivery_count = 2
            """
        )

    def test_late_arrival_updates_derived_window(self):

        self.insert_metrics(

            gmv_cents=10000,

            order_count=1,
        )

        self.execute(
            """
            UPDATE metrics_1m
            SET
                gmv_cents = gmv_cents + 20000,

                order_created_count =
                    order_created_count + 1

            WHERE window_start = ?
            """,
            (WINDOW_START,),
        )

        row = self.row(
            """
            SELECT *
            FROM v_metrics_5m
            """
        )

        self.assertEqual(
            row["gmv_cents"],
            30000,
        )

        self.assertEqual(
            row["order_created_count"],
            2,
        )

    def test_category_revenue(self):

        self.insert_metrics()

        self.execute(
            """
            INSERT INTO category_metrics_1m (
                window_start,
                category_key,
                order_item_count,
                gmv_cents,
                freight_cents
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                WINDOW_START,
                "electronics",
                1,
                10000,
                1000,
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT order_value_cents
                FROM v_category_revenue
                """
            ),

            11000,
        )

    def test_category_reconciliation(self):

        self.insert_metrics()

        self.connection.executemany(
            """
            INSERT INTO category_metrics_1m (
                window_start,
                category_key,
                order_item_count,
                gmv_cents,
                freight_cents
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            [
                (
                    WINDOW_START,
                    "electronics",
                    1,
                    10000,
                    1000,
                ),
                (
                    WINDOW_START,
                    "furniture",
                    1,
                    20000,
                    2000,
                ),
            ],
        )

        category_total = self.scalar(
            """
            SELECT SUM(gmv_cents)
            FROM category_metrics_1m
            """
        )

        metric_total = self.scalar(
            """
            SELECT SUM(gmv_cents)
            FROM metrics_1m
            """
        )

        self.assertEqual(
            category_total,
            metric_total,
        )

    def test_region_revenue(self):

        self.insert_metrics()

        self.execute(
            """
            INSERT INTO region_metrics_1m (
                window_start,
                customer_state,
                customer_city,
                order_created_count,
                order_item_count,
                gmv_cents,
                freight_cents
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                WINDOW_START,
                "SP",
                "são paulo",
                1,
                2,
                30000,
                3000,
            ),
        )

        row = self.row(
            """
            SELECT *
            FROM v_region_revenue
            """
        )

        self.assertEqual(
            row["gmv_cents"],
            30000,
        )

        self.assertEqual(
            row["order_value_cents"],
            33000,
        )

    def test_unknown_category_supported(self):

        self.insert_metrics()

        self.execute(
            """
            INSERT INTO category_metrics_1m (
                window_start,
                category_key,
                gmv_cents
            )
            VALUES (?, ?, ?)
            """,
            (
                WINDOW_START,
                "__unknown__",
                10000,
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT category_key
                FROM v_category_revenue
                """
            ),

            "__unknown__",
        )

    def test_invalid_region_state_rejected(self):

        self.insert_metrics()

        self.assert_integrity_error(
            """
            INSERT INTO region_metrics_1m (
                window_start,
                customer_state,
                customer_city
            )
            VALUES (?, ?, ?)
            """,
            (
                WINDOW_START,
                "sp",
                "são paulo",
            ),
        )


# ============================================================
# 16. DI-13 - DELIVERY PERFORMANCE
# ============================================================

class TestDeliveryPerformance(SQLiteTestCase):

    def test_on_time_delivery(self):

        self.insert_order_created()

        self.insert_delivery_completed()

        self.assertEqual(

            self.scalar(
                """
                SELECT is_late_delivery
                FROM v_delivery_performance
                """
            ),

            0,
        )

    def test_late_delivery(self):

        self.insert_order_created()

        self.insert_delivery_completed(

            make_delivery_completed(

                completed_at=(
                    "2018-08-07T10:00:00Z"
                ),
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT is_late_delivery
                FROM v_delivery_performance
                """
            ),

            1,
        )

    def test_delivery_at_exact_deadline(self):

        self.insert_order_created()

        self.insert_delivery_completed(

            make_delivery_completed(

                completed_at=ESTIMATED_AT,
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT is_late_delivery
                FROM v_delivery_performance
                """
            ),

            0,
        )

    def test_delivery_duration(self):

        self.insert_order_created()

        self.insert_delivery_completed()

        duration = self.scalar(
            """
            SELECT delivery_duration_seconds
            FROM v_delivery_performance
            """
        )

        self.assertAlmostEqual(

            duration,

            4 * 86400,

            delta=0.01,
        )

    def test_shipping_duration(self):

        self.insert_order_created()

        self.insert_delivery_dispatched()

        self.insert_delivery_completed()

        duration = self.scalar(
            """
            SELECT shipping_duration_seconds
            FROM v_delivery_performance
            """
        )

        self.assertAlmostEqual(

            duration,

            3 * 86400,

            delta=0.01,
        )

    def test_missing_order_created_duration(self):

        self.insert_delivery_completed()

        self.assertIsNone(

            self.scalar(
                """
                SELECT delivery_duration_seconds
                FROM v_delivery_performance
                """
            ),
        )

    def test_missing_dispatch_duration(self):

        self.insert_delivery_completed()

        self.assertIsNone(

            self.scalar(
                """
                SELECT shipping_duration_seconds
                FROM v_delivery_performance
                """
            ),
        )

    def test_missing_estimate_returns_null(self):

        self.insert_delivery_completed(

            make_delivery_completed(
                estimated_at=None
            ),
        )

        self.assertIsNone(

            self.scalar(
                """
                SELECT is_late_delivery
                FROM v_delivery_performance
                """
            ),
        )

    def test_estimate_fallback_to_order(self):

        self.insert_order_created()

        self.insert_delivery_completed(

            make_delivery_completed(
                estimated_at=None
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT estimated_delivery_at
                FROM v_delivery_performance
                """
            ),

            ESTIMATED_AT,
        )

    def test_negative_delivery_duration_flagged(self):

        self.insert_order_created()

        self.insert_delivery_completed(

            make_delivery_completed(

                completed_at=(
                    "2018-07-31T10:00:00Z"
                ),
            ),
        )

        row = self.row(
            """
            SELECT *
            FROM v_delivery_performance
            """
        )

        self.assertIsNone(
            row["delivery_duration_seconds"]
        )

        self.assertEqual(
            row["has_timestamp_anomaly"],
            1,
        )

    def test_negative_shipping_duration_flagged(self):

        self.insert_order_created()

        self.insert_delivery_dispatched()

        self.insert_delivery_completed(

            make_delivery_completed(

                completed_at=(
                    "2018-08-01T12:00:00Z"
                ),
            ),
        )

        row = self.row(
            """
            SELECT *
            FROM v_delivery_performance
            """
        )

        self.assertIsNone(
            row["shipping_duration_seconds"]
        )

        self.assertEqual(
            row["has_timestamp_anomaly"],
            1,
        )

    def test_incomplete_delivery_excluded(self):

        self.insert_delivery_dispatched()

        self.assertEqual(

            self.scalar(
                """
                SELECT COUNT(*)
                FROM v_delivery_performance
                """
            ),

            0,
        )


# ============================================================
# 17. DI-14 - CONSUMER CHECKPOINTS
# ============================================================

class TestConsumerCheckpoints(SQLiteTestCase):

    def test_valid_checkpoint(self):

        event = make_order_approved()

        self.insert_event(
            event,
            offset=10,
        )

        self.insert_checkpoint(

            event,

            next_offset=11,
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT next_offset
                FROM consumer_checkpoints
                """
            ),

            11,
        )

    def test_negative_next_offset_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_checkpoint(

                event,

                next_offset=-1,
            )

    def test_negative_partition_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_checkpoint(

                event,

                partition=-1,
            )

    def test_unknown_topic_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        self.insert_checkpoint(event)

        self.assert_integrity_error(
            """
            UPDATE consumer_checkpoints
            SET kafka_topic = 'unknown-topic'
            """
        )

    def test_duplicate_checkpoint_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        self.insert_checkpoint(event)

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_checkpoint(event)

    def test_missing_last_event_rejected(self):

        event = make_order_approved()

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.insert_checkpoint(event)

    def test_checkpoint_can_advance(self):

        event = make_order_approved()

        self.insert_event(
            event,
            offset=10,
        )

        self.insert_checkpoint(

            event,

            next_offset=11,
        )

        second = make_order_approved(
            order_id="order_002"
        )

        self.insert_event(
            second,
            offset=20,
        )

        self.execute(
            """
            UPDATE consumer_checkpoints
            SET
                next_offset = ?,
                last_event_id = ?
            WHERE consumer_group = ?
              AND kafka_topic = ?
              AND kafka_partition = ?
            """,
            (
                21,
                second.event_id,
                CONSUMER_GROUP,
                second.kafka_topic,
                0,
            ),
        )

        self.assertEqual(

            self.scalar(
                """
                SELECT next_offset
                FROM consumer_checkpoints
                """
            ),

            21,
        )

    def test_independent_partition_checkpoints(self):

        first = make_order_approved(
            order_id="order_001"
        )

        second = make_order_approved(
            order_id="order_002"
        )

        self.insert_event(

            first,

            offset=10,

            partition=0,
        )

        self.insert_event(

            second,

            offset=20,

            partition=1,
        )

        self.insert_checkpoint(

            first,

            next_offset=11,

            partition=0,
        )

        self.insert_checkpoint(

            second,

            next_offset=21,

            partition=1,
        )

        self.assertEqual(
            self.count("consumer_checkpoints"),
            2,
        )

    def test_empty_consumer_group_rejected(self):

        event = make_order_approved()

        self.insert_event(event)

        self.insert_checkpoint(event)

        self.assert_integrity_error(
            """
            UPDATE consumer_checkpoints
            SET consumer_group = ''
            """
        )


# ============================================================
# 18. DI-15 - WAL AND READ-ONLY ACCESS
# ============================================================

class TestWALAndReadOnly(SQLiteTestCase):

    def open_reader(self):

        uri = (
            self.db_path.resolve().as_uri()
            + "?mode=ro"
        )

        reader = sqlite3.connect(

            uri,

            uri=True,

            timeout=5.0,
        )

        self.addCleanup(
            reader.close
        )

        return reader

    def test_wal_enabled(self):

        self.assertEqual(

            self.scalar(
                "PRAGMA journal_mode"
            ),

            "wal",
        )

    def test_synchronous_full(self):

        self.assertEqual(

            self.scalar(
                "PRAGMA synchronous"
            ),

            2,
        )

    def test_foreign_keys_enabled(self):

        self.assertEqual(

            self.scalar(
                "PRAGMA foreign_keys"
            ),

            1,
        )

    def test_busy_timeout(self):

        self.assertEqual(

            self.scalar(
                "PRAGMA busy_timeout"
            ),

            5000,
        )

    def test_read_only_connection(self):

        self.insert_placeholder()

        self.connection.commit()

        reader = self.open_reader()

        count = reader.execute(
            """
            SELECT COUNT(*)
            FROM orders
            """
        ).fetchone()[0]

        self.assertEqual(
            count,
            1,
        )

    def test_read_only_write_rejected(self):

        reader = self.open_reader()

        with self.assertRaises(
            sqlite3.OperationalError
        ):

            reader.execute(
                """
                INSERT INTO orders (
                    order_id,
                    customer_id
                )
                VALUES (
                    'invalid_order',
                    'invalid_customer'
                )
                """
            )

    def test_uncommitted_data_not_visible(self):

        reader = self.open_reader()

        self.execute(
            "BEGIN IMMEDIATE"
        )

        self.insert_placeholder()

        count = reader.execute(
            """
            SELECT COUNT(*)
            FROM orders
            """
        ).fetchone()[0]

        self.assertEqual(
            count,
            0,
        )

        self.connection.rollback()

    def test_committed_data_visible_to_reader(self):

        reader = self.open_reader()

        self.execute(
            "BEGIN IMMEDIATE"
        )

        self.insert_placeholder()

        self.connection.commit()

        count = reader.execute(
            """
            SELECT COUNT(*)
            FROM orders
            """
        ).fetchone()[0]

        self.assertEqual(
            count,
            1,
        )

    def test_reader_snapshot_isolation(self):

        self.insert_placeholder(
            order_id="order_001"
        )

        self.connection.commit()

        reader = self.open_reader()

        reader.execute("BEGIN")

        first_count = reader.execute(
            """
            SELECT COUNT(*)
            FROM orders
            """
        ).fetchone()[0]

        self.assertEqual(
            first_count,
            1,
        )

        self.insert_placeholder(
            order_id="order_002"
        )

        self.connection.commit()

        snapshot_count = reader.execute(
            """
            SELECT COUNT(*)
            FROM orders
            """
        ).fetchone()[0]

        self.assertEqual(
            snapshot_count,
            1,
        )

        reader.commit()

        refreshed_count = reader.execute(
            """
            SELECT COUNT(*)
            FROM orders
            """
        ).fetchone()[0]

        self.assertEqual(
            refreshed_count,
            2,
        )

    def test_multiple_readers(self):

        self.insert_order_created()

        self.connection.commit()

        first = self.open_reader()

        second = self.open_reader()

        for reader in [first, second]:

            count = reader.execute(
                """
                SELECT COUNT(*)
                FROM order_items
                """
            ).fetchone()[0]

            self.assertEqual(
                count,
                2,
            )

    def test_second_writer_lock(self):

        second_writer = sqlite3.connect(

            self.db_path,

            timeout=0.1,
        )

        self.addCleanup(
            second_writer.close
        )

        second_writer.execute(
            "PRAGMA busy_timeout = 100"
        )

        self.execute(
            "BEGIN IMMEDIATE"
        )

        try:

            with self.assertRaisesRegex(

                sqlite3.OperationalError,

                "locked",
            ):

                second_writer.execute(
                    "BEGIN IMMEDIATE"
                )

        finally:

            self.connection.rollback()

        second_writer.execute(
            "BEGIN IMMEDIATE"
        )

        second_writer.rollback()


# ============================================================
# 19. TEST ENTRY POINT
# ============================================================

class TestExceptionPersistence(SQLiteTestCase):
    INSERT = """INSERT INTO event_exceptions
        (kafka_topic,kafka_partition,kafka_offset,policy_code,
         disposition,event_id,reason,raw_message)
        VALUES (?,?,?,?,?,?,?,?)"""

    def fixture(self, **changes):
        values = dict(kafka_topic="order-events", kafka_partition=0,
                      kafka_offset=0, policy_code="DEP-05",
                      disposition="quarantined", event_id=None,
                      reason="missing customer", raw_message=b'{"raw":true}')
        values.update(changes)
        return tuple(values.values())

    def test_exception_raw_bytes_and_defaults(self):
        raw = b"\x00\xff\n"
        self.execute(self.INSERT, self.fixture(raw_message=raw))
        row = self.execute("SELECT * FROM event_exceptions").fetchone()
        self.assertEqual(row["raw_message"], raw)
        self.assertIsNone(row["event_id"])
        self.assertTrue(row["recorded_at"].endswith("Z"))
        self.assertEqual(row["reason"], "missing customer")

    def test_exception_composite_key(self):
        self.execute(self.INSERT, self.fixture())
        for changes in (dict(kafka_topic="payment-events"),
                        dict(kafka_partition=1), dict(kafka_offset=1),
                        dict(policy_code="DEP-01")):
            self.execute(self.INSERT, self.fixture(**changes))
        self.assertEqual(self.count("event_exceptions"), 5)

    def test_duplicate_exception_rejected(self):
        self.execute(self.INSERT, self.fixture())
        self.assert_integrity_error(self.INSERT, self.fixture(reason="changed"))
        self.assertEqual(self.count("event_exceptions"), 1)
        self.assertEqual(self.scalar("SELECT reason FROM event_exceptions"), "missing customer")

    def test_exception_dispositions(self):
        for i, value in enumerate(("normalized", "excluded", "quarantined", "observed")):
            self.execute(self.INSERT, self.fixture(kafka_offset=i, disposition=value))
        for value in ("invalid", "", None):
            with self.subTest(value=value):
                self.assert_integrity_error(self.INSERT, self.fixture(kafka_offset=9, disposition=value))
        self.assertEqual(self.count("event_exceptions"), 4)

    def test_exception_nonnegative_coordinates(self):
        for field in ("kafka_partition", "kafka_offset"):
            with self.subTest(field=field):
                self.assert_integrity_error(self.INSERT, self.fixture(**{field: -1}))

    def test_exception_required_fields(self):
        for field in ("kafka_topic", "kafka_partition", "kafka_offset", "policy_code",
                      "disposition", "reason", "raw_message"):
            with self.subTest(field=field):
                self.assert_integrity_error(self.INSERT, self.fixture(**{field: None}))

    def test_exception_strict_types(self):
        for changes in (dict(raw_message="not bytes"), dict(kafka_offset=1.5),
                        dict(kafka_partition="invalid"), dict(reason=b"bytes")):
            with self.subTest(changes=changes):
                self.assert_integrity_error(self.INSERT, self.fixture(**changes))

    def test_identity_mapping_uniqueness(self):
        sql = "INSERT INTO customer_identity_map(canonical_id,raw_id) VALUES (?,?)"
        self.execute(sql, ("canonical-a", "raw-a"))
        self.assert_integrity_error(sql, ("canonical-a", "raw-a"))
        self.assert_integrity_error(sql, ("canonical-b", "raw-a"))
        self.execute(sql, ("canonical-b", "raw-b"))
        self.assertEqual(self.count("customer_identity_map"), 2)

    def test_identity_collision_rejected(self):
        sql = "INSERT INTO customer_identity_map(canonical_id,raw_id) VALUES (?,?)"
        self.execute(sql, ("abc", '"abc"'))
        self.assert_integrity_error(sql, ("abc", "abc"))
        self.assertEqual(self.scalar("SELECT raw_id FROM customer_identity_map"), '"abc"')

    def test_identity_required_and_strict_types(self):
        sql = "INSERT INTO customer_identity_map(canonical_id,raw_id) VALUES (?,?)"
        for pair in ((None, "raw"), ("canonical", None), (b"canonical", "raw"), ("canonical", b"raw")):
            with self.subTest(pair=pair):
                self.assert_integrity_error(sql, pair)

    def test_new_tables_reinitialization(self):
        self.execute(self.INSERT, self.fixture())
        self.execute("INSERT INTO customer_identity_map VALUES (?,?)", ("abc", '"abc"'))
        self.connection.commit()
        before = [tuple(r) for r in self.execute("SELECT * FROM event_exceptions")]
        self.connection.executescript(self.schema_sql)
        self.assertEqual([tuple(r) for r in self.execute("SELECT * FROM event_exceptions")], before)
        self.assertEqual([tuple(r) for r in self.execute("SELECT * FROM customer_identity_map")], [("abc", '"abc"')])
        self.assertEqual(self.scalar("PRAGMA user_version"), EXPECTED_SCHEMA_VERSION)
        self.assertEqual(self.scalar("PRAGMA integrity_check"), "ok")


if __name__ == "__main__":

    unittest.main(
        verbosity=2,
    )