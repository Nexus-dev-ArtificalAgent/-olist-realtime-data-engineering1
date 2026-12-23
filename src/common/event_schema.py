"""
OLIST REALTIME PROJECT

Module  : Common Event Schema
File    : src/common/event_schema.py
Version : 1.0.0
Phase   : 04.2 - Common Core

Purpose:
    Define the shared event contract for the Olist
    Lambda Architecture.

Design principles:
    - Deterministic event identity
    - Idempotency by design
    - Strict schema validation
    - UTC timestamp normalization
    - Exact monetary representation
    - JSON interoperability
    - Storage-independent event contract
    - No network side effects
"""

from __future__ import annotations

import json
import re

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from types import MappingProxyType
from typing import Any, Mapping
from uuid import UUID, uuid5

from src.common.config import KafkaTopics


# ============================================================
# 1. MODULE CONSTANTS
# ============================================================

SCHEMA_VERSION = "1.0.0"

SUPPORTED_SCHEMA_VERSIONS = frozenset({
    SCHEMA_VERSION,
})

EVENT_NAMESPACE = UUID(
    "ed12b812-6137-4b2e-8b30-13c994d69201"
)

UTC = timezone.utc

TOPICS = KafkaTopics()

MAX_EVENT_SIZE_BYTES = 900_000

ENVELOPE_FIELDS = frozenset({
    "event_id",
    "event_type",
    "event_time",
    "producer_time",
    "schema_version",
    "payload",
})


# ============================================================
# 2. EXCEPTIONS
# ============================================================

class EventSchemaError(ValueError):
    """Base exception for event contract violations."""


class EventValidationError(EventSchemaError):
    """Raised when event data is invalid."""


class EventSerializationError(EventSchemaError):
    """Raised when event serialization fails."""


class EventDeserializationError(EventSchemaError):
    """Raised when event deserialization fails."""


class UnsupportedSchemaVersionError(EventSchemaError):
    """Raised when an event schema version is unsupported."""


# ============================================================
# 3. EVENT TYPE REGISTRY
# ============================================================

class EventType(str, Enum):

    ORDER_CREATED = "order.created"

    ORDER_APPROVED = "order.approved"

    PAYMENT_RECORDED = "payment.recorded"

    DELIVERY_DISPATCHED = "delivery.dispatched"

    DELIVERY_COMPLETED = "delivery.completed"


EVENT_TOPIC_MAP: Mapping[EventType, str] = MappingProxyType({

    EventType.ORDER_CREATED:
        TOPICS.order_events,

    EventType.ORDER_APPROVED:
        TOPICS.order_events,

    EventType.PAYMENT_RECORDED:
        TOPICS.payment_events,

    EventType.DELIVERY_DISPATCHED:
        TOPICS.delivery_events,

    EventType.DELIVERY_COMPLETED:
        TOPICS.delivery_events,
})


# ============================================================
# 4. EVENT TYPE UTILITIES
# ============================================================

def normalize_event_type(
    event_type: EventType | str,
) -> EventType:

    try:
        return EventType(event_type)

    except (ValueError, TypeError):
        raise EventValidationError(
            "Unsupported event type."
        ) from None


def get_event_topic(
    event_type: EventType | str,
) -> str:

    normalized = normalize_event_type(
        event_type
    )

    return EVENT_TOPIC_MAP[normalized]


# ============================================================
# 5. TIMESTAMP UTILITIES
# ============================================================

def utc_now() -> datetime:

    return datetime.now(UTC)


def normalize_timestamp(
    value: datetime | str,
    *,
    field_name: str = "timestamp",
) -> datetime:
    """
    Convert an explicitly timezone-aware timestamp to UTC.

    Naive timestamps are rejected.

    Source timezone interpretation belongs to the producer.
    """

    if isinstance(value, str):

        raw_value = value.strip()

        if raw_value.endswith("Z"):
            raw_value = (
                raw_value[:-1] + "+00:00"
            )

        try:
            value = datetime.fromisoformat(
                raw_value
            )

        except ValueError:
            raise EventValidationError(
                f"{field_name} must be a valid ISO timestamp."
            ) from None

    if not isinstance(value, datetime):

        raise EventValidationError(
            f"{field_name} must be a datetime or ISO string."
        )

    if (
        value.tzinfo is None
        or value.utcoffset() is None
    ):

        raise EventValidationError(
            f"{field_name} must include timezone information."
        )

    try:

        return value.astimezone(UTC)

    except (ValueError, OverflowError):

        raise EventValidationError(
            f"{field_name} cannot be normalized to UTC."
        ) from None


def format_timestamp(
    value: datetime | str,
) -> str:

    normalized = normalize_timestamp(value)

    return normalized.isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")


# ============================================================
# 6. BASIC FIELD VALIDATORS
# ============================================================

def validate_string(
    value: Any,
    field_name: str,
    *,
    max_length: int = 512,
) -> str:

    if not isinstance(value, str):

        raise EventValidationError(
            f"{field_name} must be a string."
        )

    if not value or not value.strip():

        raise EventValidationError(
            f"{field_name} cannot be empty."
        )

    if value != value.strip():

        raise EventValidationError(
            f"{field_name} cannot contain surrounding whitespace."
        )

    if len(value) > max_length:

        raise EventValidationError(
            f"{field_name} exceeds maximum length."
        )

    return value


def validate_identifier(
    value: Any,
    field_name: str,
) -> str:

    identifier = validate_string(
        value,
        field_name,
        max_length=128,
    )

    if not re.fullmatch(
        r"[A-Za-z0-9_-]+",
        identifier,
    ):

        raise EventValidationError(
            f"{field_name} contains invalid characters."
        )

    return identifier


def validate_integer(
    value: Any,
    field_name: str,
    *,
    minimum: int = 0,
    maximum: int = 2_147_483_647,
) -> int:

    if type(value) is not int:

        raise EventValidationError(
            f"{field_name} must be an integer."
        )

    if not minimum <= value <= maximum:

        raise EventValidationError(
            f"{field_name} is outside the allowed range."
        )

    return value


def validate_boolean(
    value: Any,
    field_name: str,
) -> bool:

    if type(value) is not bool:

        raise EventValidationError(
            f"{field_name} must be a boolean."
        )

    return value


def validate_object(
    value: Any,
    field_name: str,
) -> Mapping[str, Any]:

    if not isinstance(value, Mapping):

        raise EventValidationError(
            f"{field_name} must be an object."
        )

    if any(
        not isinstance(key, str)
        for key in value
    ):

        raise EventValidationError(
            f"{field_name} must contain string keys."
        )

    return value


def validate_fields(
    data: Mapping[str, Any],
    *,
    required: set[str],
    optional: set[str] | None = None,
    field_name: str = "payload",
) -> None:

    optional = optional or set()

    actual_fields = set(data)

    missing = required - actual_fields

    unexpected = (
        actual_fields - required - optional
    )

    if missing:

        raise EventValidationError(
            f"{field_name} missing fields: "
            + ", ".join(sorted(missing))
        )

    if unexpected:

        raise EventValidationError(
            f"{field_name} contains unexpected fields: "
            + ", ".join(sorted(unexpected))
        )


# ============================================================
# 7. MONETARY VALUE VALIDATION
# ============================================================

def normalize_money(
    value: Decimal | str | int,
    *,
    field_name: str,
) -> str:
    """
    Normalize monetary values to exact decimal strings.

    Floating-point input is deliberately rejected.
    """

    if isinstance(value, bool):

        raise EventValidationError(
            f"{field_name} must be a decimal value."
        )

    if not isinstance(
        value,
        (Decimal, str, int),
    ):

        raise EventValidationError(
            f"{field_name} must use Decimal, string or integer."
        )

    if isinstance(value, str):

        if not re.fullmatch(
            r"[0-9]+(?:\.[0-9]+)?",
            value,
        ):

            raise EventValidationError(
                f"{field_name} has invalid decimal format."
            )

    try:

        amount = Decimal(value)

    except (
        InvalidOperation,
        ValueError,
        TypeError,
    ):

        raise EventValidationError(
            f"{field_name} is not a valid decimal."
        ) from None

    if not amount.is_finite():

        raise EventValidationError(
            f"{field_name} must be finite."
        )

    if amount < 0:

        raise EventValidationError(
            f"{field_name} cannot be negative."
        )

    if amount > Decimal("999999999999.99"):

        raise EventValidationError(
            f"{field_name} exceeds the supported monetary range."
        )

    if amount.is_zero():
        return "0.00"

    if amount.as_tuple().exponent < -2:

        raise EventValidationError(
            f"{field_name} cannot exceed two decimal places."
        )

    return format(amount, ".2f")


# ============================================================
# 8. COMMON PAYLOAD VALIDATION
# ============================================================

def validate_order_identity(
    payload: Mapping[str, Any],
) -> dict[str, Any]:

    return {

        "order_id": validate_identifier(
            payload["order_id"],
            "order_id",
        ),

        "customer_id": validate_identifier(
            payload["customer_id"],
            "customer_id",
        ),
    }


def normalize_optional_timestamp(
    value: Any,
    field_name: str,
) -> str | None:

    if value is None:
        return None

    normalized = normalize_timestamp(
        value,
        field_name=field_name,
    )

    return format_timestamp(normalized)


# ============================================================
# 9. ORDER ITEM VALIDATION
# ============================================================

def validate_order_item(
    item: Any,
) -> dict[str, Any]:

    item = validate_object(
        item,
        "order_item",
    )

    validate_fields(
        item,
        required={
            "order_item_id",
            "product_id",
            "seller_id",
            "product_category_name",
            "price",
            "freight_value",
        },
        field_name="order_item",
    )

    category = item["product_category_name"]

    if category is not None:

        category = validate_string(
            category,
            "product_category_name",
        )

    return {

        "order_item_id": validate_integer(
            item["order_item_id"],
            "order_item_id",
            minimum=1,
        ),

        "product_id": validate_identifier(
            item["product_id"],
            "product_id",
        ),

        "seller_id": validate_identifier(
            item["seller_id"],
            "seller_id",
        ),

        "product_category_name": category,

        "price": normalize_money(
            item["price"],
            field_name="price",
        ),

        "freight_value": normalize_money(
            item["freight_value"],
            field_name="freight_value",
        ),
    }


# ============================================================
# 10. ORDER CREATED PAYLOAD
# ============================================================

def validate_order_created_payload(
    payload: Mapping[str, Any],
) -> dict[str, Any]:

    validate_fields(
        payload,
        required={
            "order_id",
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
            "items",
        },
        optional={
            "estimated_delivery_date",
        },
    )

    normalized = validate_order_identity(
        payload
    )

    state = validate_string(
        payload["customer_state"],
        "customer_state",
        max_length=2,
    )

    if not re.fullmatch(
        r"[A-Z]{2}",
        state,
    ):

        raise EventValidationError(
            "customer_state must use a two-letter state code."
        )

    raw_items = payload["items"]

    if not isinstance(
        raw_items,
        (list, tuple),
    ):

        raise EventValidationError(
            "items must be an array."
        )

    items = [
        validate_order_item(item)
        for item in raw_items
    ]

    item_ids = [
        item["order_item_id"]
        for item in items
    ]

    if len(item_ids) != len(set(item_ids)):

        raise EventValidationError(
            "Duplicate order_item_id detected."
        )

    items.sort(
        key=lambda item: item["order_item_id"]
    )

    normalized.update({

        "customer_unique_id": validate_identifier(
            payload["customer_unique_id"],
            "customer_unique_id",
        ),

        "customer_city": validate_string(
            payload["customer_city"],
            "customer_city",
        ),

        "customer_state": state,

        "estimated_delivery_date":
            normalize_optional_timestamp(
                payload.get("estimated_delivery_date"),
                "estimated_delivery_date",
            ),

        "items": items,
    })

    return normalized


# ============================================================
# 11. ORDER APPROVED PAYLOAD
# ============================================================

def validate_order_approved_payload(
    payload: Mapping[str, Any],
) -> dict[str, Any]:

    validate_fields(
        payload,
        required={
            "order_id",
            "customer_id",
        },
    )

    return validate_order_identity(
        payload
    )


# ============================================================
# 12. PAYMENT RECORDED PAYLOAD
# ============================================================

def validate_payment_recorded_payload(
    payload: Mapping[str, Any],
) -> dict[str, Any]:

    validate_fields(
        payload,
        required={
            "order_id",
            "customer_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
            "timestamp_source",
            "timestamp_is_proxy",
        },
    )

    normalized = validate_order_identity(
        payload
    )

    timestamp_source = validate_string(
        payload["timestamp_source"],
        "timestamp_source",
    )

    timestamp_is_proxy = validate_boolean(
        payload["timestamp_is_proxy"],
        "timestamp_is_proxy",
    )

    if timestamp_source != "order_approved_at":

        raise EventValidationError(
            "Payment timestamp_source must be order_approved_at."
        )

    if not timestamp_is_proxy:

        raise EventValidationError(
            "Payment timestamp must be explicitly marked as proxy."
        )

    normalized.update({

        "payment_sequential": validate_integer(
            payload["payment_sequential"],
            "payment_sequential",
            minimum=1,
        ),

        "payment_type": validate_string(
            payload["payment_type"],
            "payment_type",
            max_length=64,
        ),

        "payment_installments": validate_integer(
            payload["payment_installments"],
            "payment_installments",
            minimum=0,
        ),

        "payment_value": normalize_money(
            payload["payment_value"],
            field_name="payment_value",
        ),

        "timestamp_source": timestamp_source,

        "timestamp_is_proxy": timestamp_is_proxy,
    })

    return normalized


# ============================================================
# 13. DELIVERY DISPATCHED PAYLOAD
# ============================================================

def validate_delivery_dispatched_payload(
    payload: Mapping[str, Any],
) -> dict[str, Any]:

    validate_fields(
        payload,
        required={
            "order_id",
            "customer_id",
        },
    )

    return validate_order_identity(
        payload
    )


# ============================================================
# 14. DELIVERY COMPLETED PAYLOAD
# ============================================================

def validate_delivery_completed_payload(
    payload: Mapping[str, Any],
) -> dict[str, Any]:

    validate_fields(
        payload,
        required={
            "order_id",
            "customer_id",
        },
        optional={
            "estimated_delivery_date",
        },
    )

    normalized = validate_order_identity(
        payload
    )

    normalized.update({

        "estimated_delivery_date":
            normalize_optional_timestamp(
                payload.get("estimated_delivery_date"),
                "estimated_delivery_date",
            ),
    })

    return normalized


# ============================================================
# 15. PAYLOAD VALIDATOR REGISTRY
# ============================================================

PAYLOAD_VALIDATORS = MappingProxyType({

    EventType.ORDER_CREATED:
        validate_order_created_payload,

    EventType.ORDER_APPROVED:
        validate_order_approved_payload,

    EventType.PAYMENT_RECORDED:
        validate_payment_recorded_payload,

    EventType.DELIVERY_DISPATCHED:
        validate_delivery_dispatched_payload,

    EventType.DELIVERY_COMPLETED:
        validate_delivery_completed_payload,
})


def validate_payload(
    event_type: EventType | str,
    payload: Mapping[str, Any],
) -> dict[str, Any]:

    normalized_type = normalize_event_type(
        event_type
    )

    payload = validate_object(
        payload,
        "payload",
    )

    validator = PAYLOAD_VALIDATORS[
        normalized_type
    ]

    return validator(payload)


# ============================================================
# 16. IMMUTABLE PAYLOAD UTILITIES
# ============================================================

def freeze_json(
    value: Any,
) -> Any:

    if isinstance(value, Mapping):

        return MappingProxyType({

            key: freeze_json(item)

            for key, item in value.items()
        })

    if isinstance(value, (list, tuple)):

        return tuple(
            freeze_json(item)
            for item in value
        )

    return value


def thaw_json(
    value: Any,
) -> Any:

    if isinstance(value, Mapping):

        return {

            key: thaw_json(item)

            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):

        return [
            thaw_json(item)
            for item in value
        ]

    return value


# ============================================================
# 17. DETERMINISTIC EVENT ID
# ============================================================

def generate_event_id(
    event_type: EventType | str,
    payload: Mapping[str, Any],
) -> str:

    normalized_type = normalize_event_type(
        event_type
    )

    payload = validate_object(
        payload,
        "payload",
    )

    order_id = validate_identifier(
        payload.get("order_id"),
        "order_id",
    )

    identity: list[str | int] = [

        "olist",

        normalized_type.value,

        order_id,
    ]

    if normalized_type == EventType.PAYMENT_RECORDED:

        payment_sequential = validate_integer(
            payload.get("payment_sequential"),
            "payment_sequential",
            minimum=1,
        )

        identity.append(
            payment_sequential
        )

    canonical_identity = json.dumps(
        identity,
        ensure_ascii=True,
        separators=(",", ":"),
    )

    return str(
        uuid5(
            EVENT_NAMESPACE,
            canonical_identity,
        )
    )


def validate_event_id(
    event_id: Any,
    event_type: EventType,
    payload: Mapping[str, Any],
) -> str:

    event_id = validate_string(
        event_id,
        "event_id",
        max_length=36,
    )

    try:

        parsed = UUID(event_id)

    except ValueError:

        raise EventValidationError(
            "event_id must be a valid UUID."
        ) from None

    if parsed.version != 5:

        raise EventValidationError(
            "event_id must use UUID version 5."
        )

    expected_id = generate_event_id(
        event_type,
        payload,
    )

    if event_id != expected_id:

        raise EventValidationError(
            "event_id does not match the deterministic identity."
        )

    return event_id


# ============================================================
# 18. SCHEMA VERSION VALIDATION
# ============================================================

def validate_schema_version(
    schema_version: Any,
) -> str:

    if not isinstance(
        schema_version,
        str,
    ):

        raise UnsupportedSchemaVersionError(
            "schema_version must be a string."
        )

    if (
        schema_version
        not in SUPPORTED_SCHEMA_VERSIONS
    ):

        raise UnsupportedSchemaVersionError(
            "Unsupported event schema version."
        )

    return schema_version


# ============================================================
# 19. EVENT ENVELOPE
# ============================================================

@dataclass(frozen=True, slots=True)
class EventEnvelope:

    event_id: str

    event_type: EventType

    event_time: datetime

    producer_time: datetime

    schema_version: str

    payload: Mapping[str, Any]

    def __post_init__(self) -> None:

        version = validate_schema_version(
            self.schema_version
        )

        event_type = normalize_event_type(
            self.event_type
        )

        event_time = normalize_timestamp(
            self.event_time,
            field_name="event_time",
        )

        producer_time = normalize_timestamp(
            self.producer_time,
            field_name="producer_time",
        )

        payload = validate_payload(
            event_type,
            self.payload,
        )

        event_id = validate_event_id(
            self.event_id,
            event_type,
            payload,
        )

        object.__setattr__(
            self,
            "schema_version",
            version,
        )

        object.__setattr__(
            self,
            "event_type",
            event_type,
        )

        object.__setattr__(
            self,
            "event_time",
            event_time,
        )

        object.__setattr__(
            self,
            "producer_time",
            producer_time,
        )

        object.__setattr__(
            self,
            "event_id",
            event_id,
        )

        object.__setattr__(
            self,
            "payload",
            freeze_json(payload),
        )

    @property
    def order_id(self) -> str:

        return self.payload["order_id"]

    @property
    def kafka_topic(self) -> str:

        return get_event_topic(
            self.event_type
        )

    @property
    def kafka_key(self) -> str:

        return self.order_id

    def kafka_key_bytes(self) -> bytes:

        return self.kafka_key.encode(
            "utf-8"
        )

    def to_dict(self) -> dict[str, Any]:

        return {

            "event_id": self.event_id,

            "event_type": self.event_type.value,

            "event_time": format_timestamp(
                self.event_time
            ),

            "producer_time": format_timestamp(
                self.producer_time
            ),

            "schema_version": self.schema_version,

            "payload": thaw_json(
                self.payload
            ),
        }

    def to_json(self) -> str:

        return serialize_event(self)

    def to_bytes(self) -> bytes:

        return self.to_json().encode(
            "utf-8"
        )


# ============================================================
# 20. EVENT FACTORY
# ============================================================

def create_event(
    *,
    event_type: EventType | str,
    event_time: datetime | str,
    payload: Mapping[str, Any],
    producer_time: datetime | str | None = None,
) -> EventEnvelope:

    normalized_type = normalize_event_type(
        event_type
    )

    normalized_payload = validate_payload(
        normalized_type,
        payload,
    )

    event_id = generate_event_id(
        normalized_type,
        normalized_payload,
    )

    return EventEnvelope(

        event_id=event_id,

        event_type=normalized_type,

        event_time=normalize_timestamp(
            event_time,
            field_name="event_time",
        ),

        producer_time=normalize_timestamp(
            (
                producer_time
                if producer_time is not None
                else utc_now()
            ),
            field_name="producer_time",
        ),

        schema_version=SCHEMA_VERSION,

        payload=normalized_payload,
    )


# ============================================================
# 21. JSON SERIALIZATION
# ============================================================

def serialize_event(
    event: EventEnvelope,
) -> str:

    if not isinstance(
        event,
        EventEnvelope,
    ):

        raise EventSerializationError(
            "Expected an EventEnvelope instance."
        )

    try:

        serialized = json.dumps(

            event.to_dict(),

            ensure_ascii=False,

            allow_nan=False,

            sort_keys=True,

            separators=(",", ":"),
        )

        encoded_size = len(
            serialized.encode("utf-8")
        )

    except (
        TypeError,
        ValueError,
        UnicodeError,
    ):

        raise EventSerializationError(
            "Event cannot be serialized as valid UTF-8 JSON."
        ) from None

    if encoded_size > MAX_EVENT_SIZE_BYTES:

        raise EventSerializationError(
            "Event exceeds maximum serialized size."
        )

    return serialized


# ============================================================
# 22. STRICT JSON PARSING
# ============================================================

def reject_duplicate_json_keys(
    pairs: list[tuple[str, Any]],
) -> dict[str, Any]:

    result: dict[str, Any] = {}

    for key, value in pairs:

        if key in result:

            raise EventDeserializationError(
                "Duplicate JSON object key detected."
            )

        result[key] = value

    return result


def reject_json_constant(
    value: str,
) -> None:

    raise EventDeserializationError(
        "Non-finite JSON number is not supported."
    )


# ============================================================
# 23. EVENT DESERIALIZATION
# ============================================================

def event_from_dict(
    data: Mapping[str, Any],
) -> EventEnvelope:

    data = validate_object(
        data,
        "event",
    )

    validate_fields(
        data,
        required=set(ENVELOPE_FIELDS),
        field_name="event",
    )

    return EventEnvelope(

        event_id=data["event_id"],

        event_type=data["event_type"],

        event_time=data["event_time"],

        producer_time=data["producer_time"],

        schema_version=data["schema_version"],

        payload=data["payload"],
    )


def deserialize_event(
    raw_event: str | bytes,
) -> EventEnvelope:

    if not isinstance(
        raw_event,
        (str, bytes),
    ):

        raise EventDeserializationError(
            "Event input must be a string or bytes."
        )

    try:

        if isinstance(raw_event, bytes):

            if len(raw_event) > MAX_EVENT_SIZE_BYTES:

                raise EventDeserializationError(
                    "Event exceeds maximum serialized size."
                )

            raw_event = raw_event.decode(
                "utf-8",
                errors="strict",
            )

        elif (
            len(raw_event.encode("utf-8"))
            > MAX_EVENT_SIZE_BYTES
        ):

            raise EventDeserializationError(
                "Event exceeds maximum serialized size."
            )

        data = json.loads(

            raw_event,

            object_pairs_hook=reject_duplicate_json_keys,

            parse_constant=reject_json_constant,
        )

    except (
        UnicodeError,
        json.JSONDecodeError,
        RecursionError,
    ):

        raise EventDeserializationError(
            "Invalid UTF-8 JSON event."
        ) from None

    return event_from_dict(data)


# ============================================================
# 24. KAFKA MESSAGE VALIDATION
# ============================================================

def validate_kafka_message(
    *,
    topic: str,
    key: str | bytes | None,
    value: str | bytes,
) -> EventEnvelope:
    """
    Validate the event and its Kafka routing metadata.
    """

    event = deserialize_event(
        value
    )

    if topic != event.kafka_topic:

        raise EventValidationError(
            "Kafka topic does not match event type."
        )

    if isinstance(key, bytes):

        try:

            key = key.decode(
                "utf-8",
                errors="strict",
            )

        except UnicodeError:

            raise EventValidationError(
                "Kafka key is not valid UTF-8."
            ) from None

    if key != event.kafka_key:

        raise EventValidationError(
            "Kafka key must match payload.order_id."
        )

    return event


# ============================================================
# 25. BUSINESS CONTENT COMPARISON
# ============================================================

def canonical_business_content(
    event: EventEnvelope,
) -> str:
    """
    Canonical event content excluding producer_time.

    Used to detect conflicting data for the same event_id.
    """

    data = event.to_dict()

    data.pop(
        "producer_time"
    )

    return json.dumps(

        data,

        ensure_ascii=False,

        allow_nan=False,

        sort_keys=True,

        separators=(",", ":"),
    )


def same_business_event(
    first: EventEnvelope,
    second: EventEnvelope,
) -> bool:

    return (
        canonical_business_content(first)
        ==
        canonical_business_content(second)
    )


# ============================================================
# 26. SCHEMA DIAGNOSTICS
# ============================================================

def schema_summary() -> dict[str, Any]:

    return {

        "schema_version": SCHEMA_VERSION,

        "supported_schema_versions": sorted(
            SUPPORTED_SCHEMA_VERSIONS
        ),

        "event_id_strategy": "UUIDv5",

        "event_namespace": str(
            EVENT_NAMESPACE
        ),

        "timestamp_standard": "UTC ISO 8601",

        "monetary_representation": "Decimal String",

        "message_key_field": TOPICS.message_key_field,

        "max_event_size_bytes": MAX_EVENT_SIZE_BYTES,

        "envelope_fields": sorted(
            ENVELOPE_FIELDS
        ),

        "event_types": {

            event_type.value: topic

            for event_type, topic
            in EVENT_TOPIC_MAP.items()
        },
    }


def main() -> None:

    print(
        json.dumps(

            schema_summary(),

            indent=4,

            ensure_ascii=False,
        )
    )

    print()

    print(
        "Event schema diagnostics: SUCCESS"
    )


if __name__ == "__main__":
    main()