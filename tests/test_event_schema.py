"""
OLIST REALTIME PROJECT

Module  : Event Schema Unit Tests
File    : tests/test_event_schema.py
Version : 1.0.0
Phase   : 04.3 - Automated Unit Testing

Purpose:
    Validate the shared event contract before implementing
    the speed, batch and serving layers.

Testing principles:
    - Deterministic test data
    - No external infrastructure
    - No network connections
    - No persistent database writes
    - Positive and negative validation
    - Replay identity consistency
    - Data integrity and immutability

Run:
    python -m unittest tests.test_event_schema -v
"""

from __future__ import annotations

import json
import unittest

from dataclasses import FrozenInstanceError
from datetime import datetime, timezone
from decimal import Decimal
from uuid import UUID, uuid4

from src.common.config import KafkaTopics

from src.common.event_schema import (
    SCHEMA_VERSION,
    SUPPORTED_SCHEMA_VERSIONS,
    EVENT_NAMESPACE,
    EVENT_TOPIC_MAP,
    MAX_EVENT_SIZE_BYTES,
    ENVELOPE_FIELDS,
    EventType,
    EventEnvelope,
    EventSchemaError,
    EventValidationError,
    EventSerializationError,
    EventDeserializationError,
    UnsupportedSchemaVersionError,
    create_event,
    generate_event_id,
    get_event_topic,
    normalize_event_type,
    normalize_timestamp,
    format_timestamp,
    normalize_money,
    validate_payload,
    serialize_event,
    deserialize_event,
    event_from_dict,
    validate_kafka_message,
    canonical_business_content,
    same_business_event,
    schema_summary,
)


# ============================================================
# 1. TEST CONSTANTS
# ============================================================

UTC = timezone.utc

TEST_ORDER_ID = "order_001"

TEST_CUSTOMER_ID = "customer_001"

TEST_CUSTOMER_UNIQUE_ID = "customer_unique_001"

TEST_EVENT_TIME = "2018-08-01T10:00:00Z"

TEST_PRODUCER_TIME = "2026-12-20T12:00:00Z"

TEST_SECOND_PRODUCER_TIME = "2026-12-20T12:01:00Z"

TEST_ESTIMATED_DELIVERY = "2018-08-15T00:00:00Z"

EXPECTED_APPROVED_EVENT_ID = (
    "aff41ee6-638d-5f17-8244-9ca9cdf3bbff"
)


# ============================================================
# 2. TEST FIXTURES
# ============================================================

def order_identity_payload() -> dict:

    return {
        "order_id": TEST_ORDER_ID,
        "customer_id": TEST_CUSTOMER_ID,
    }


def order_item_payload(
    item_id: int = 1,
) -> dict:

    return {
        "order_item_id": item_id,
        "product_id": f"product_{item_id:03d}",
        "seller_id": f"seller_{item_id:03d}",
        "product_category_name": "electronics",
        "price": "100.25",
        "freight_value": "15.50",
    }


def order_created_payload() -> dict:

    return {
        **order_identity_payload(),

        "customer_unique_id":
            TEST_CUSTOMER_UNIQUE_ID,

        "customer_city":
            "são paulo",

        "customer_state":
            "SP",

        "estimated_delivery_date":
            TEST_ESTIMATED_DELIVERY,

        "items": [
            order_item_payload(1),
            order_item_payload(2),
        ],
    }


def payment_recorded_payload(
    sequential: int = 1,
) -> dict:

    return {
        **order_identity_payload(),

        "payment_sequential":
            sequential,

        "payment_type":
            "credit_card",

        "payment_installments":
            2,

        "payment_value":
            "150.25",

        "timestamp_source":
            "order_approved_at",

        "timestamp_is_proxy":
            True,
    }


def delivery_completed_payload() -> dict:

    return {
        **order_identity_payload(),

        "estimated_delivery_date":
            TEST_ESTIMATED_DELIVERY,
    }


def payload_for_event(
    event_type: EventType,
) -> dict:

    factories = {

        EventType.ORDER_CREATED:
            order_created_payload,

        EventType.ORDER_APPROVED:
            order_identity_payload,

        EventType.PAYMENT_RECORDED:
            payment_recorded_payload,

        EventType.DELIVERY_DISPATCHED:
            order_identity_payload,

        EventType.DELIVERY_COMPLETED:
            delivery_completed_payload,
    }

    return factories[event_type]()


def build_event(
    event_type: EventType = EventType.ORDER_APPROVED,
    *,
    payload: dict | None = None,
    event_time: str | datetime = TEST_EVENT_TIME,
    producer_time: str | datetime = TEST_PRODUCER_TIME,
) -> EventEnvelope:

    return create_event(

        event_type=event_type,

        event_time=event_time,

        producer_time=producer_time,

        payload=(
            payload_for_event(event_type)
            if payload is None
            else payload
        ),
    )


# ============================================================
# 3. EVENT REGISTRY TESTS
# ============================================================

class TestEventRegistry(unittest.TestCase):

    def test_schema_version(self):

        self.assertEqual(
            SCHEMA_VERSION,
            "1.0.0",
        )

    def test_supported_schema_versions(self):

        self.assertIn(
            SCHEMA_VERSION,
            SUPPORTED_SCHEMA_VERSIONS,
        )

    def test_event_type_count(self):

        self.assertEqual(
            len(EventType),
            5,
        )

    def test_exact_event_types(self):

        expected = {
            "order.created",
            "order.approved",
            "payment.recorded",
            "delivery.dispatched",
            "delivery.completed",
        }

        actual = {
            event_type.value
            for event_type in EventType
        }

        self.assertEqual(actual, expected)

    def test_exact_topic_mapping(self):

        expected = {

            EventType.ORDER_CREATED:
                "order-events",

            EventType.ORDER_APPROVED:
                "order-events",

            EventType.PAYMENT_RECORDED:
                "payment-events",

            EventType.DELIVERY_DISPATCHED:
                "delivery-events",

            EventType.DELIVERY_COMPLETED:
                "delivery-events",
        }

        self.assertEqual(
            dict(EVENT_TOPIC_MAP),
            expected,
        )

    def test_config_topic_integration(self):

        topics = KafkaTopics()

        self.assertEqual(
            set(EVENT_TOPIC_MAP.values()),
            set(topics.all_topics()),
        )

        self.assertEqual(
            topics.message_key_field,
            "order_id",
        )

    def test_event_type_normalization(self):

        for event_type in EventType:

            with self.subTest(
                event_type=event_type
            ):

                self.assertEqual(
                    normalize_event_type(
                        event_type.value
                    ),
                    event_type,
                )

    def test_unknown_event_type_rejected(self):

        with self.assertRaises(
            EventValidationError
        ):

            normalize_event_type(
                "unknown.event"
            )

    def test_topic_registry_is_immutable(self):

        with self.assertRaises(TypeError):

            EVENT_TOPIC_MAP[
                EventType.ORDER_CREATED
            ] = "invalid-topic"

    def test_envelope_fields(self):

        self.assertEqual(

            ENVELOPE_FIELDS,

            {
                "event_id",
                "event_type",
                "event_time",
                "producer_time",
                "schema_version",
                "payload",
            },
        )

    def test_schema_summary(self):

        summary = schema_summary()

        self.assertEqual(
            summary["schema_version"],
            SCHEMA_VERSION,
        )

        self.assertEqual(
            summary["event_id_strategy"],
            "UUIDv5",
        )

        self.assertEqual(
            summary["message_key_field"],
            "order_id",
        )


# ============================================================
# 4. DETERMINISTIC EVENT ID TESTS
# ============================================================

class TestEventIdentity(unittest.TestCase):

    def test_event_id_is_uuid5(self):

        event = build_event()

        parsed = UUID(event.event_id)

        self.assertEqual(
            parsed.version,
            5,
        )

    def test_fixed_event_namespace(self):

        self.assertEqual(

            str(EVENT_NAMESPACE),

            "ed12b812-6137-4b2e-8b30-13c994d69201",
        )

    def test_golden_event_id(self):

        event = build_event()

        self.assertEqual(
            event.event_id,
            EXPECTED_APPROVED_EVENT_ID,
        )

    def test_deterministic_identity(self):

        first = build_event()

        second = build_event()

        self.assertEqual(
            first.event_id,
            second.event_id,
        )

    def test_producer_time_does_not_change_identity(self):

        first = build_event()

        second = build_event(
            producer_time=TEST_SECOND_PRODUCER_TIME,
        )

        self.assertNotEqual(
            first.producer_time,
            second.producer_time,
        )

        self.assertEqual(
            first.event_id,
            second.event_id,
        )

    def test_different_orders_have_different_ids(self):

        first = build_event()

        second = build_event(

            payload={
                **order_identity_payload(),
                "order_id": "order_002",
            },
        )

        self.assertNotEqual(
            first.event_id,
            second.event_id,
        )

    def test_different_event_types_have_different_ids(self):

        event_ids = {

            build_event(event_type).event_id

            for event_type in EventType
        }

        self.assertEqual(
            len(event_ids),
            len(EventType),
        )

    def test_payment_sequence_changes_identity(self):

        first = build_event(

            EventType.PAYMENT_RECORDED,

            payload=payment_recorded_payload(1),
        )

        second = build_event(

            EventType.PAYMENT_RECORDED,

            payload=payment_recorded_payload(2),
        )

        self.assertNotEqual(
            first.event_id,
            second.event_id,
        )

    def test_payload_field_order_does_not_change_identity(self):

        payload = order_identity_payload()

        reversed_payload = dict(
            reversed(list(payload.items()))
        )

        first = generate_event_id(
            EventType.ORDER_APPROVED,
            payload,
        )

        second = generate_event_id(
            EventType.ORDER_APPROVED,
            reversed_payload,
        )

        self.assertEqual(first, second)

    def test_event_time_change_keeps_identity(self):

        first = build_event()

        second = build_event(
            event_time="2018-08-02T10:00:00Z",
        )

        self.assertEqual(
            first.event_id,
            second.event_id,
        )

        self.assertFalse(
            same_business_event(first, second)
        )

    def test_random_uuid_rejected(self):

        data = build_event().to_dict()

        data["event_id"] = str(uuid4())

        with self.assertRaises(
            EventValidationError
        ):

            event_from_dict(data)

    def test_wrong_valid_uuid5_rejected(self):

        first = build_event()

        second = build_event(

            payload={
                **order_identity_payload(),
                "order_id": "order_002",
            },
        )

        data = first.to_dict()

        data["event_id"] = second.event_id

        with self.assertRaises(
            EventValidationError
        ):

            event_from_dict(data)


# ============================================================
# 5. ORDER CREATED TESTS
# ============================================================

class TestOrderCreated(unittest.TestCase):

    def test_valid_order_created(self):

        event = build_event(
            EventType.ORDER_CREATED
        )

        self.assertEqual(
            event.order_id,
            TEST_ORDER_ID,
        )

        self.assertEqual(
            len(event.payload["items"]),
            2,
        )

    def test_items_are_sorted(self):

        payload = order_created_payload()

        payload["items"].reverse()

        event = build_event(

            EventType.ORDER_CREATED,

            payload=payload,
        )

        actual = [

            item["order_item_id"]

            for item in event.payload["items"]
        ]

        self.assertEqual(
            actual,
            [1, 2],
        )

    def test_duplicate_item_id_rejected(self):

        payload = order_created_payload()

        payload["items"] = [
            order_item_payload(1),
            order_item_payload(1),
        ]

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.ORDER_CREATED,
                payload=payload,
            )

    def test_empty_items_allowed(self):

        payload = order_created_payload()

        payload["items"] = []

        event = build_event(
            EventType.ORDER_CREATED,
            payload=payload,
        )

        self.assertEqual(
            len(event.payload["items"]),
            0,
        )

    def test_null_category_allowed(self):

        payload = order_created_payload()

        payload["items"][0][
            "product_category_name"
        ] = None

        event = build_event(
            EventType.ORDER_CREATED,
            payload=payload,
        )

        self.assertIsNone(

            event.payload["items"][0][
                "product_category_name"
            ],
        )

    def test_missing_estimated_delivery_allowed(self):

        payload = order_created_payload()

        payload.pop(
            "estimated_delivery_date"
        )

        event = build_event(
            EventType.ORDER_CREATED,
            payload=payload,
        )

        self.assertIsNone(

            event.payload[
                "estimated_delivery_date"
            ],
        )

    def test_estimated_delivery_normalized(self):

        event = build_event(
            EventType.ORDER_CREATED
        )

        self.assertEqual(

            event.payload[
                "estimated_delivery_date"
            ],

            "2018-08-15T00:00:00.000000Z",
        )

    def test_invalid_state_codes_rejected(self):

        for state in [
            "",
            "sp",
            "S",
            "SAO",
            "12",
        ]:

            with self.subTest(state=state):

                payload = order_created_payload()

                payload["customer_state"] = state

                with self.assertRaises(
                    EventValidationError
                ):

                    build_event(
                        EventType.ORDER_CREATED,
                        payload=payload,
                    )

    def test_missing_required_fields_rejected(self):

        required_fields = [

            "order_id",
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
            "items",
        ]

        for field in required_fields:

            with self.subTest(field=field):

                payload = order_created_payload()

                payload.pop(field)

                with self.assertRaises(
                    EventValidationError
                ):

                    build_event(
                        EventType.ORDER_CREATED,
                        payload=payload,
                    )

    def test_invalid_item_collection_rejected(self):

        payload = order_created_payload()

        payload["items"] = {}

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.ORDER_CREATED,
                payload=payload,
            )

    def test_invalid_item_id_rejected(self):

        for value in [
            0,
            -1,
            True,
            "1",
            1.5,
        ]:

            with self.subTest(value=value):

                payload = order_created_payload()

                payload["items"][0][
                    "order_item_id"
                ] = value

                with self.assertRaises(
                    EventValidationError
                ):

                    build_event(
                        EventType.ORDER_CREATED,
                        payload=payload,
                    )

    def test_missing_item_field_rejected(self):

        payload = order_created_payload()

        payload["items"][0].pop("price")

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.ORDER_CREATED,
                payload=payload,
            )

    def test_unknown_item_field_rejected(self):

        payload = order_created_payload()

        payload["items"][0][
            "unknown_field"
        ] = "invalid"

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.ORDER_CREATED,
                payload=payload,
            )

    def test_item_money_normalization(self):

        payload = order_created_payload()

        payload["items"][0]["price"] = "100"

        payload["items"][0][
            "freight_value"
        ] = "15.5"

        event = build_event(
            EventType.ORDER_CREATED,
            payload=payload,
        )

        item = event.payload["items"][0]

        self.assertEqual(
            item["price"],
            "100.00",
        )

        self.assertEqual(
            item["freight_value"],
            "15.50",
        )


# ============================================================
# 6. ORDER APPROVED TESTS
# ============================================================

class TestOrderApproved(unittest.TestCase):

    def test_valid_order_approved(self):

        event = build_event(
            EventType.ORDER_APPROVED
        )

        self.assertEqual(
            event.event_type,
            EventType.ORDER_APPROVED,
        )

        self.assertEqual(
            dict(event.payload),
            order_identity_payload(),
        )

    def test_missing_order_id_rejected(self):

        with self.assertRaises(
            EventValidationError
        ):

            build_event(

                payload={
                    "customer_id": TEST_CUSTOMER_ID,
                },
            )

    def test_missing_customer_id_rejected(self):

        with self.assertRaises(
            EventValidationError
        ):

            build_event(

                payload={
                    "order_id": TEST_ORDER_ID,
                },
            )

    def test_invalid_identifiers_rejected(self):

        for value in [
            "",
            " ",
            "order 001",
            "order/001",
            None,
            123,
        ]:

            with self.subTest(value=value):

                payload = order_identity_payload()

                payload["order_id"] = value

                with self.assertRaises(
                    EventValidationError
                ):

                    build_event(
                        payload=payload
                    )

    def test_unknown_payload_field_rejected(self):

        payload = order_identity_payload()

        payload["unknown_field"] = "invalid"

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                payload=payload
            )


# ============================================================
# 7. PAYMENT RECORDED TESTS
# ============================================================

class TestPaymentRecorded(unittest.TestCase):

    def test_valid_payment_recorded(self):

        event = build_event(
            EventType.PAYMENT_RECORDED
        )

        self.assertEqual(
            event.payload["payment_value"],
            "150.25",
        )

        self.assertEqual(
            event.payload["payment_sequential"],
            1,
        )

    def test_payment_timestamp_source(self):

        event = build_event(
            EventType.PAYMENT_RECORDED
        )

        self.assertEqual(

            event.payload["timestamp_source"],

            "order_approved_at",
        )

        self.assertIs(

            event.payload["timestamp_is_proxy"],

            True,
        )

    def test_false_proxy_rejected(self):

        payload = payment_recorded_payload()

        payload["timestamp_is_proxy"] = False

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.PAYMENT_RECORDED,
                payload=payload,
            )

    def test_non_boolean_proxy_rejected(self):

        for value in [
            "true",
            1,
            None,
        ]:

            with self.subTest(value=value):

                payload = payment_recorded_payload()

                payload["timestamp_is_proxy"] = value

                with self.assertRaises(
                    EventValidationError
                ):

                    build_event(
                        EventType.PAYMENT_RECORDED,
                        payload=payload,
                    )

    def test_wrong_timestamp_source_rejected(self):

        payload = payment_recorded_payload()

        payload["timestamp_source"] = (
            "order_purchase_timestamp"
        )

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.PAYMENT_RECORDED,
                payload=payload,
            )

    def test_invalid_payment_sequence_rejected(self):

        for value in [
            0,
            -1,
            True,
            "1",
            1.5,
        ]:

            with self.subTest(value=value):

                payload = payment_recorded_payload()

                payload["payment_sequential"] = value

                with self.assertRaises(
                    EventValidationError
                ):

                    build_event(
                        EventType.PAYMENT_RECORDED,
                        payload=payload,
                    )

    def test_zero_installments_allowed(self):

        payload = payment_recorded_payload()

        payload["payment_installments"] = 0

        event = build_event(
            EventType.PAYMENT_RECORDED,
            payload=payload,
        )

        self.assertEqual(
            event.payload["payment_installments"],
            0,
        )

    def test_negative_installments_rejected(self):

        payload = payment_recorded_payload()

        payload["payment_installments"] = -1

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.PAYMENT_RECORDED,
                payload=payload,
            )

    def test_zero_payment_allowed(self):

        payload = payment_recorded_payload()

        payload["payment_value"] = "0"

        event = build_event(
            EventType.PAYMENT_RECORDED,
            payload=payload,
        )

        self.assertEqual(
            event.payload["payment_value"],
            "0.00",
        )

    def test_missing_payment_fields_rejected(self):

        for field in payment_recorded_payload():

            with self.subTest(field=field):

                payload = payment_recorded_payload()

                payload.pop(field)

                with self.assertRaises(
                    EventValidationError
                ):

                    build_event(
                        EventType.PAYMENT_RECORDED,
                        payload=payload,
                    )

    def test_payment_key_consistency(self):

        first = build_event(

            EventType.PAYMENT_RECORDED,

            payload=payment_recorded_payload(1),
        )

        second = build_event(

            EventType.PAYMENT_RECORDED,

            payload=payment_recorded_payload(2),
        )

        self.assertEqual(
            first.kafka_key,
            second.kafka_key,
        )

        self.assertNotEqual(
            first.event_id,
            second.event_id,
        )


# ============================================================
# 8. DELIVERY EVENT TESTS
# ============================================================

class TestDeliveryEvents(unittest.TestCase):

    def test_valid_delivery_dispatched(self):

        event = build_event(
            EventType.DELIVERY_DISPATCHED
        )

        self.assertEqual(
            event.kafka_topic,
            "delivery-events",
        )

        self.assertEqual(
            dict(event.payload),
            order_identity_payload(),
        )

    def test_valid_delivery_completed(self):

        event = build_event(
            EventType.DELIVERY_COMPLETED
        )

        self.assertEqual(

            event.payload[
                "estimated_delivery_date"
            ],

            "2018-08-15T00:00:00.000000Z",
        )

    def test_delivery_without_estimate_allowed(self):

        event = build_event(

            EventType.DELIVERY_COMPLETED,

            payload=order_identity_payload(),
        )

        self.assertIsNone(

            event.payload[
                "estimated_delivery_date"
            ],
        )

    def test_delivery_invalid_estimate_rejected(self):

        payload = delivery_completed_payload()

        payload["estimated_delivery_date"] = (
            "invalid-date"
        )

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.DELIVERY_COMPLETED,
                payload=payload,
            )

    def test_delivery_naive_estimate_rejected(self):

        payload = delivery_completed_payload()

        payload["estimated_delivery_date"] = (
            "2018-08-15T00:00:00"
        )

        with self.assertRaises(
            EventValidationError
        ):

            build_event(
                EventType.DELIVERY_COMPLETED,
                payload=payload,
            )

    def test_delivery_events_have_distinct_ids(self):

        dispatched = build_event(
            EventType.DELIVERY_DISPATCHED
        )

        completed = build_event(
            EventType.DELIVERY_COMPLETED
        )

        self.assertNotEqual(
            dispatched.event_id,
            completed.event_id,
        )

        self.assertEqual(
            dispatched.kafka_key,
            completed.kafka_key,
        )

    def test_delivery_required_fields(self):

        for event_type in [

            EventType.DELIVERY_DISPATCHED,

            EventType.DELIVERY_COMPLETED,
        ]:

            with self.subTest(
                event_type=event_type
            ):

                with self.assertRaises(
                    EventValidationError
                ):

                    build_event(
                        event_type,
                        payload={
                            "order_id": TEST_ORDER_ID
                        },
                    )


# ============================================================
# 9. TIMESTAMP TESTS
# ============================================================

class TestTimestamps(unittest.TestCase):

    def test_utc_timestamp(self):

        value = normalize_timestamp(
            "2018-08-01T10:00:00Z"
        )

        self.assertEqual(
            value.tzinfo,
            UTC,
        )

    def test_negative_timezone_offset(self):

        actual = format_timestamp(
            "2018-08-01T10:00:00-03:00"
        )

        self.assertEqual(
            actual,
            "2018-08-01T13:00:00.000000Z",
        )

    def test_positive_timezone_offset(self):

        actual = format_timestamp(
            "2018-08-01T10:00:00+07:00"
        )

        self.assertEqual(
            actual,
            "2018-08-01T03:00:00.000000Z",
        )

    def test_timezone_day_boundary(self):

        actual = format_timestamp(
            "2018-08-01T23:00:00-03:00"
        )

        self.assertEqual(
            actual,
            "2018-08-02T02:00:00.000000Z",
        )

    def test_microsecond_precision(self):

        actual = format_timestamp(
            "2018-08-01T10:00:00.123456Z"
        )

        self.assertEqual(
            actual,
            "2018-08-01T10:00:00.123456Z",
        )

    def test_aware_datetime_accepted(self):

        value = datetime(
            2018, 8, 1, 10, 0, 0,
            tzinfo=UTC,
        )

        self.assertEqual(
            normalize_timestamp(value),
            value,
        )

    def test_naive_datetime_rejected(self):

        value = datetime(
            2018, 8, 1, 10, 0, 0
        )

        with self.assertRaises(
            EventValidationError
        ):

            normalize_timestamp(value)

    def test_invalid_timestamp_rejected(self):

        cases = [

            "",
            "not-a-date",
            "2018-08-01",
            "2018-08-01T10:00:00",
            "2018-02-30T10:00:00Z",
            None,
            123456,
        ]

        for value in cases:

            with self.subTest(value=value):

                with self.assertRaises(
                    EventValidationError
                ):

                    normalize_timestamp(value)

    def test_event_and_producer_time_are_distinct(self):

        event = build_event()

        self.assertNotEqual(
            event.event_time,
            event.producer_time,
        )

    def test_invalid_producer_time_rejected(self):

        with self.assertRaises(
            EventValidationError
        ):

            build_event(

                producer_time=(
                    "2026-12-20T12:00:00"
                ),
            )


# ============================================================
# 10. MONETARY VALUE TESTS
# ============================================================

class TestMonetaryValues(unittest.TestCase):

    def test_integer_money(self):

        self.assertEqual(

            normalize_money(
                100,
                field_name="price",
            ),

            "100.00",
        )

    def test_decimal_string_money(self):

        self.assertEqual(

            normalize_money(
                "100.5",
                field_name="price",
            ),

            "100.50",
        )

    def test_decimal_object_money(self):

        self.assertEqual(

            normalize_money(
                Decimal("150.25"),
                field_name="price",
            ),

            "150.25",
        )

    def test_zero_money(self):

        for value in [
            0,
            "0",
            "0.00",
            Decimal("0"),
        ]:

            with self.subTest(value=value):

                self.assertEqual(

                    normalize_money(
                        value,
                        field_name="price",
                    ),

                    "0.00",
                )

    def test_minimum_positive_money(self):

        self.assertEqual(

            normalize_money(
                "0.01",
                field_name="price",
            ),

            "0.01",
        )

    def test_maximum_money(self):

        self.assertEqual(

            normalize_money(
                "999999999999.99",
                field_name="price",
            ),

            "999999999999.99",
        )

    def test_money_above_maximum_rejected(self):

        with self.assertRaises(
            EventValidationError
        ):

            normalize_money(
                "1000000000000.00",
                field_name="price",
            )

    def test_excess_precision_rejected(self):

        with self.assertRaises(
            EventValidationError
        ):

            normalize_money(
                "10.123",
                field_name="price",
            )

    def test_float_money_rejected(self):

        with self.assertRaises(
            EventValidationError
        ):

            normalize_money(
                150.25,
                field_name="price",
            )

    def test_invalid_money_rejected(self):

        cases = [

            "-1.00",
            -1,
            Decimal("-1.00"),
            "",
            "abc",
            "1,000.00",
            "1e3",
            True,
            None,
            Decimal("NaN"),
            Decimal("Infinity"),
        ]

        for value in cases:

            with self.subTest(value=value):

                with self.assertRaises(
                    EventValidationError
                ):

                    normalize_money(
                        value,
                        field_name="price",
                    )

    def test_exact_decimal_arithmetic(self):

        first = normalize_money(
            "0.10",
            field_name="price",
        )

        second = normalize_money(
            "0.20",
            field_name="price",
        )

        result = (
            Decimal(first)
            + Decimal(second)
        )

        self.assertEqual(
            result,
            Decimal("0.30"),
        )


# ============================================================
# 11. SERIALIZATION TESTS
# ============================================================

class TestSerialization(unittest.TestCase):

    def test_all_event_types_round_trip(self):

        for event_type in EventType:

            with self.subTest(
                event_type=event_type
            ):

                original = build_event(
                    event_type
                )

                decoded = deserialize_event(
                    original.to_bytes()
                )

                self.assertEqual(

                    original.to_dict(),

                    decoded.to_dict(),
                )

    def test_serialization_returns_string(self):

        event = build_event()

        self.assertIsInstance(
            serialize_event(event),
            str,
        )

    def test_bytes_serialization(self):

        event = build_event()

        self.assertIsInstance(
            event.to_bytes(),
            bytes,
        )

    def test_string_deserialization(self):

        event = build_event()

        decoded = deserialize_event(
            event.to_json()
        )

        self.assertEqual(
            decoded.to_dict(),
            event.to_dict(),
        )

    def test_utf8_preservation(self):

        event = build_event(
            EventType.ORDER_CREATED
        )

        decoded = deserialize_event(
            event.to_bytes()
        )

        self.assertEqual(

            decoded.payload["customer_city"],

            "são paulo",
        )

    def test_canonical_serialization(self):

        first = build_event()

        second = build_event()

        self.assertEqual(
            first.to_json(),
            second.to_json(),
        )

    def test_envelope_contains_exact_fields(self):

        event = build_event()

        data = json.loads(
            event.to_json()
        )

        self.assertEqual(
            set(data),
            ENVELOPE_FIELDS,
        )

    def test_dict_round_trip(self):

        event = build_event()

        restored = event_from_dict(
            event.to_dict()
        )

        self.assertEqual(
            restored.to_dict(),
            event.to_dict(),
        )

    def test_invalid_serialization_type(self):

        with self.assertRaises(
            EventSerializationError
        ):

            serialize_event({})


# ============================================================
# 12. KAFKA ROUTING TESTS
# ============================================================

class TestKafkaRouting(unittest.TestCase):

    def test_all_event_types_route_correctly(self):

        for event_type in EventType:

            with self.subTest(
                event_type=event_type
            ):

                event = build_event(
                    event_type
                )

                self.assertEqual(

                    event.kafka_topic,

                    get_event_topic(event_type),
                )

                self.assertEqual(
                    event.kafka_key,
                    TEST_ORDER_ID,
                )

    def test_kafka_key_bytes(self):

        event = build_event()

        self.assertEqual(

            event.kafka_key_bytes(),

            TEST_ORDER_ID.encode("utf-8"),
        )

    def test_valid_kafka_message(self):

        event = build_event()

        restored = validate_kafka_message(

            topic=event.kafka_topic,

            key=event.kafka_key_bytes(),

            value=event.to_bytes(),
        )

        self.assertEqual(
            restored.to_dict(),
            event.to_dict(),
        )

    def test_wrong_topic_rejected(self):

        event = build_event()

        with self.assertRaises(
            EventValidationError
        ):

            validate_kafka_message(

                topic="payment-events",

                key=event.kafka_key,

                value=event.to_bytes(),
            )

    def test_wrong_key_rejected(self):

        event = build_event()

        with self.assertRaises(
            EventValidationError
        ):

            validate_kafka_message(

                topic=event.kafka_topic,

                key="wrong-order",

                value=event.to_bytes(),
            )

    def test_null_key_rejected(self):

        event = build_event()

        with self.assertRaises(
            EventValidationError
        ):

            validate_kafka_message(

                topic=event.kafka_topic,

                key=None,

                value=event.to_bytes(),
            )

    def test_invalid_utf8_key_rejected(self):

        event = build_event()

        with self.assertRaises(
            EventValidationError
        ):

            validate_kafka_message(

                topic=event.kafka_topic,

                key=b"\xff\xfe",

                value=event.to_bytes(),
            )

    def test_all_event_types_share_order_key(self):

        keys = {

            build_event(event_type).kafka_key

            for event_type in EventType
        }

        self.assertEqual(
            keys,
            {TEST_ORDER_ID},
        )


# ============================================================
# 13. BUSINESS CONFLICT DETECTION TESTS
# ============================================================

class TestConflictDetection(unittest.TestCase):

    def test_identical_business_event(self):

        first = build_event()

        second = build_event()

        self.assertTrue(
            same_business_event(first, second)
        )

    def test_producer_time_ignored(self):

        first = build_event()

        second = build_event(

            producer_time=(
                TEST_SECOND_PRODUCER_TIME
            ),
        )

        self.assertTrue(
            same_business_event(first, second)
        )

    def test_canonical_content_excludes_producer_time(self):

        event = build_event()

        content = json.loads(
            canonical_business_content(event)
        )

        self.assertNotIn(
            "producer_time",
            content,
        )

        self.assertIn(
            "event_time",
            content,
        )

        self.assertIn(
            "event_id",
            content,
        )

    def test_payment_value_conflict(self):

        first = build_event(
            EventType.PAYMENT_RECORDED
        )

        payload = payment_recorded_payload()

        payload["payment_value"] = "200.00"

        second = build_event(
            EventType.PAYMENT_RECORDED,
            payload=payload,
        )

        self.assertEqual(
            first.event_id,
            second.event_id,
        )

        self.assertFalse(
            same_business_event(first, second)
        )

    def test_customer_identity_conflict(self):

        first = build_event()

        second = build_event(

            payload={
                **order_identity_payload(),
                "customer_id": "customer_002",
            },
        )

        self.assertEqual(
            first.event_id,
            second.event_id,
        )

        self.assertFalse(
            same_business_event(first, second)
        )

    def test_event_time_conflict(self):

        first = build_event()

        second = build_event(

            event_time=(
                "2018-08-01T11:00:00Z"
            ),
        )

        self.assertEqual(
            first.event_id,
            second.event_id,
        )

        self.assertFalse(
            same_business_event(first, second)
        )

    def test_item_order_is_not_conflict(self):

        first = build_event(
            EventType.ORDER_CREATED
        )

        payload = order_created_payload()

        payload["items"].reverse()

        second = build_event(
            EventType.ORDER_CREATED,
            payload=payload,
        )

        self.assertTrue(
            same_business_event(first, second)
        )

    def test_equivalent_money_is_not_conflict(self):

        first_payload = payment_recorded_payload()

        first_payload["payment_value"] = "150"

        second_payload = payment_recorded_payload()

        second_payload["payment_value"] = "150.00"

        first = build_event(
            EventType.PAYMENT_RECORDED,
            payload=first_payload,
        )

        second = build_event(
            EventType.PAYMENT_RECORDED,
            payload=second_payload,
        )

        self.assertTrue(
            same_business_event(first, second)
        )


# ============================================================
# 14. IMMUTABILITY TESTS
# ============================================================

class TestImmutability(unittest.TestCase):

    def test_envelope_is_frozen(self):

        event = build_event()

        with self.assertRaises(
            FrozenInstanceError
        ):

            event.event_id = "modified"

    def test_payload_is_immutable(self):

        event = build_event()

        with self.assertRaises(TypeError):

            event.payload[
                "order_id"
            ] = "modified"

    def test_nested_item_is_immutable(self):

        event = build_event(
            EventType.ORDER_CREATED
        )

        with self.assertRaises(TypeError):

            event.payload["items"][0][
                "price"
            ] = "999.00"

    def test_items_collection_is_immutable(self):

        event = build_event(
            EventType.ORDER_CREATED
        )

        with self.assertRaises(TypeError):

            event.payload["items"][0] = {}

    def test_source_payload_mutation_isolated(self):

        payload = order_created_payload()

        event = build_event(
            EventType.ORDER_CREATED,
            payload=payload,
        )

        payload["items"][0]["price"] = (
            "999.00"
        )

        self.assertEqual(

            event.payload["items"][0]["price"],

            "100.25",
        )

    def test_exported_dict_mutation_isolated(self):

        event = build_event(
            EventType.ORDER_CREATED
        )

        exported = event.to_dict()

        exported["payload"]["items"][0][
            "price"
        ] = "999.00"

        self.assertEqual(

            event.payload["items"][0]["price"],

            "100.25",
        )


# ============================================================
# 15. SCHEMA VERSION TESTS
# ============================================================

class TestSchemaVersion(unittest.TestCase):

    def test_current_version_assigned(self):

        event = build_event()

        self.assertEqual(
            event.schema_version,
            SCHEMA_VERSION,
        )

    def test_supported_version_accepted(self):

        data = build_event().to_dict()

        restored = event_from_dict(data)

        self.assertEqual(
            restored.schema_version,
            SCHEMA_VERSION,
        )

    def test_unsupported_version_rejected(self):

        for version in [

            "0.0.1",
            "2.0.0",
            "99.0.0",
            "",
            None,
            1,
        ]:

            with self.subTest(version=version):

                data = build_event().to_dict()

                data["schema_version"] = version

                with self.assertRaises(
                    UnsupportedSchemaVersionError
                ):

                    event_from_dict(data)

    def test_missing_version_rejected(self):

        data = build_event().to_dict()

        data.pop("schema_version")

        with self.assertRaises(
            EventValidationError
        ):

            event_from_dict(data)


# ============================================================
# 16. MESSAGE SIZE TESTS
# ============================================================

class TestMessageSize(unittest.TestCase):

    def test_normal_event_within_limit(self):

        event = build_event(
            EventType.ORDER_CREATED
        )

        self.assertLessEqual(

            len(event.to_bytes()),

            MAX_EVENT_SIZE_BYTES,
        )

    def test_oversized_bytes_rejected(self):

        oversized = (
            b"x" * (MAX_EVENT_SIZE_BYTES + 1)
        )

        with self.assertRaisesRegex(
            EventDeserializationError,
            "maximum serialized size",
        ):

            deserialize_event(oversized)

    def test_oversized_string_rejected(self):

        oversized = (
            "x" * (MAX_EVENT_SIZE_BYTES + 1)
        )

        with self.assertRaisesRegex(
            EventDeserializationError,
            "maximum serialized size",
        ):

            deserialize_event(oversized)

    def test_utf8_size_is_measured_in_bytes(self):

        oversized = (
            "é" * (
                MAX_EVENT_SIZE_BYTES // 2 + 1
            )
        )

        self.assertLess(
            len(oversized),
            MAX_EVENT_SIZE_BYTES,
        )

        self.assertGreater(
            len(oversized.encode("utf-8")),
            MAX_EVENT_SIZE_BYTES,
        )

        with self.assertRaisesRegex(
            EventDeserializationError,
            "maximum serialized size",
        ):

            deserialize_event(oversized)

    def test_oversized_serialized_event_rejected(self):

        payload = order_created_payload()

        items = []

        for item_id in range(1, 1501):

            item = order_item_payload(
                item_id
            )

            item["product_category_name"] = (
                "x" * 512
            )

            items.append(item)

        payload["items"] = items

        event = build_event(
            EventType.ORDER_CREATED,
            payload=payload,
        )

        with self.assertRaisesRegex(
            EventSerializationError,
            "maximum serialized size",
        ):

            event.to_bytes()


# ============================================================
# 17. INVALID INPUT TESTS
# ============================================================

class TestInvalidInput(unittest.TestCase):

    def test_malformed_json_rejected(self):

        with self.assertRaises(
            EventDeserializationError
        ):

            deserialize_event(
                "{invalid"
            )

    def test_duplicate_json_keys_rejected(self):

        with self.assertRaises(
            EventDeserializationError
        ):

            deserialize_event(
                '{"event_id":"a","event_id":"b"}'
            )

    def test_nested_duplicate_json_keys_rejected(self):

        with self.assertRaises(
            EventDeserializationError
        ):

            deserialize_event(

                '{"payload":'
                '{"order_id":"a","order_id":"b"}}'
            )

    def test_non_finite_json_numbers_rejected(self):

        for value in [

            "NaN",
            "Infinity",
            "-Infinity",
        ]:

            with self.subTest(value=value):

                raw = (
                    '{"value":' + value + '}'
                )

                with self.assertRaises(
                    EventDeserializationError
                ):

                    deserialize_event(raw)

    def test_invalid_utf8_rejected(self):

        with self.assertRaises(
            EventDeserializationError
        ):

            deserialize_event(
                b"\xff\xfe"
            )

    def test_non_object_json_rejected(self):

        for raw in [

            "null",
            "[]",
            "123",
            '"string"',
            "true",
        ]:

            with self.subTest(raw=raw):

                with self.assertRaises(
                    EventSchemaError
                ):

                    deserialize_event(raw)

    def test_invalid_deserialization_type_rejected(self):

        for value in [

            None,
            123,
            {},
            [],
        ]:

            with self.subTest(value=value):

                with self.assertRaises(
                    EventDeserializationError
                ):

                    deserialize_event(value)

    def test_missing_envelope_fields_rejected(self):

        for field in ENVELOPE_FIELDS:

            with self.subTest(field=field):

                data = build_event().to_dict()

                data.pop(field)

                with self.assertRaises(
                    EventSchemaError
                ):

                    event_from_dict(data)

    def test_unknown_envelope_field_rejected(self):

        data = build_event().to_dict()

        data["unknown_field"] = "invalid"

        with self.assertRaises(
            EventValidationError
        ):

            event_from_dict(data)

    def test_non_object_payload_rejected(self):

        for payload in [

            None,
            [],
            "invalid",
            123,
        ]:

            with self.subTest(payload=payload):

                with self.assertRaises(
                    EventValidationError
                ):

                    validate_payload(

                        EventType.ORDER_APPROVED,

                        payload,
                    )

    def test_non_string_payload_key_rejected(self):

        payload = order_identity_payload()

        payload[123] = "invalid"

        with self.assertRaises(
            EventValidationError
        ):

            validate_payload(

                EventType.ORDER_APPROVED,

                payload,
            )


# ============================================================
# 18. TEST ENTRY POINT
# ============================================================

if __name__ == "__main__":

    unittest.main(
        verbosity=2,
    )