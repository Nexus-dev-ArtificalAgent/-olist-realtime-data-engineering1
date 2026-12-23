-- ============================================================
-- OLIST REALTIME PROJECT
--
-- Module   : ClickHouse Historical OLAP Database
-- File     : clickhouse/init.sql
-- Version  : 1.0.0
-- Phase    : 05.2 - Batch Layer Database Schema
--
-- Target   : ClickHouse 24.8
-- Database : olist_analytics
--
-- Design principles:
--   - Immutable raw event ingestion
--   - Deterministic event identity
--   - Explicit canonicalization
--   - Replay-safe analytical queries
--   - Exact monetary representation
--   - Batch processing lineage
--   - Historical event-time aggregation
--   - SQLite reconciliation compatibility
--   - Non-destructive initialization
-- ============================================================


-- ============================================================
-- 1. DATABASE
-- ============================================================

CREATE DATABASE IF NOT EXISTS olist_analytics;

USE olist_analytics;


-- ============================================================
-- 2. SCHEMA METADATA
-- ============================================================

CREATE TABLE IF NOT EXISTS schema_metadata
(
    metadata_key String,

    metadata_value String,

    updated_at DateTime64(6, 'UTC')
        DEFAULT now64(6),

    version UInt64
        DEFAULT toUnixTimestamp64Micro(now64(6))
)
ENGINE = ReplacingMergeTree(version)
ORDER BY metadata_key;


INSERT INTO schema_metadata
(
    metadata_key,
    metadata_value
)
SELECT
    metadata_key,
    metadata_value
FROM values(
    'metadata_key String, metadata_value String',

    ('schema_version', '1.0.0'),

    ('database_role', 'historical_olap_store'),

    ('event_schema_version', '1.0.0'),

    ('currency', 'BRL'),

    ('monetary_representation', 'decimal'),

    ('monetary_scale', '2'),

    ('timestamp_standard', 'UTC'),

    ('aggregation_granularity_seconds', '60')
)
WHERE metadata_key NOT IN
(
    SELECT metadata_key
    FROM schema_metadata
);


-- ============================================================
-- 3. RAW EVENTS
--
-- Append-oriented raw event ledger.
--
-- Duplicate ingestion is permitted.
-- Canonical views resolve logical event identity.
--
-- business_content_hash must be SHA-256 of
-- canonical_business_content(event).
--
-- producer_time is excluded from the business fingerprint.
-- ============================================================

CREATE TABLE IF NOT EXISTS raw_events
(
    event_id UUID,

    event_type LowCardinality(String),

    event_time DateTime64(6, 'UTC'),

    producer_time DateTime64(6, 'UTC'),

    schema_version LowCardinality(String),

    order_id String,

    customer_id String,

    payload_json String,

    raw_event_json String,

    business_content_hash FixedString(64),

    kafka_topic LowCardinality(String),

    kafka_partition UInt32,

    kafka_offset UInt64,

    source_bucket LowCardinality(String),

    source_object_key String,

    source_object_etag String DEFAULT '',

    batch_id UUID,

    ingested_at DateTime64(6, 'UTC')
        DEFAULT now64(6),

    CONSTRAINT raw_event_type_valid
        CHECK event_type IN
        (
            'order.created',
            'order.approved',
            'payment.recorded',
            'delivery.dispatched',
            'delivery.completed'
        ),

    CONSTRAINT raw_schema_version_valid
        CHECK schema_version = '1.0.0',

    CONSTRAINT raw_order_id_valid
        CHECK length(order_id) BETWEEN 1 AND 128,

    CONSTRAINT raw_customer_id_valid
        CHECK length(customer_id) BETWEEN 1 AND 128,

    CONSTRAINT raw_hash_valid
        CHECK match(
            business_content_hash,
            '^[0-9a-f]{64}$'
        ),

    CONSTRAINT raw_payload_json_valid
        CHECK isValidJSON(payload_json),

    CONSTRAINT raw_event_json_valid
        CHECK isValidJSON(raw_event_json),

    CONSTRAINT raw_topic_routing_valid
        CHECK
        (
            (
                event_type IN
                (
                    'order.created',
                    'order.approved'
                )
                AND kafka_topic = 'order-events'
            )
            OR
            (
                event_type = 'payment.recorded'
                AND kafka_topic = 'payment-events'
            )
            OR
            (
                event_type IN
                (
                    'delivery.dispatched',
                    'delivery.completed'
                )
                AND kafka_topic = 'delivery-events'
            )
        )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY
(
    event_time,
    event_type,
    order_id,
    event_id
)
SETTINGS index_granularity = 8192;


-- ============================================================
-- 4. BATCH RUNS
--
-- Each batch execution has a unique batch_id.
--
-- State transitions are appended with increasing version.
-- ============================================================

CREATE TABLE IF NOT EXISTS batch_runs
(
    batch_id UUID,

    batch_name LowCardinality(String),

    status LowCardinality(String),

    started_at DateTime64(6, 'UTC'),

    completed_at Nullable(DateTime64(6, 'UTC')),

    source_bucket String,

    source_prefix String DEFAULT '',

    source_object_count UInt64 DEFAULT 0,

    raw_event_count UInt64 DEFAULT 0,

    canonical_event_count UInt64 DEFAULT 0,

    duplicate_event_count UInt64 DEFAULT 0,

    conflicting_event_count UInt64 DEFAULT 0,

    rejected_event_count UInt64 DEFAULT 0,

    order_count UInt64 DEFAULT 0,

    order_item_count UInt64 DEFAULT 0,

    payment_count UInt64 DEFAULT 0,

    delivery_count UInt64 DEFAULT 0,

    min_event_time Nullable(DateTime64(6, 'UTC')),

    max_event_time Nullable(DateTime64(6, 'UTC')),

    error_message String DEFAULT '',

    version UInt64,

    updated_at DateTime64(6, 'UTC')
        DEFAULT now64(6),

    CONSTRAINT batch_status_valid
        CHECK status IN
        (
            'running',
            'completed',
            'failed'
        ),

    CONSTRAINT batch_completion_valid
        CHECK
        (
            (
                status = 'running'
                AND isNull(completed_at)
            )
            OR
            (
                status IN ('completed', 'failed')
                AND isNotNull(completed_at)
            )
        ),

    CONSTRAINT batch_version_valid
        CHECK version > 0
)
ENGINE = ReplacingMergeTree(version)
ORDER BY batch_id;


-- ============================================================
-- 5. EVENT CONFLICTS
--
-- Audit records for conflicting business content.
--
-- A conflict must not be resolved by blindly choosing
-- the most recently ingested event.
-- ============================================================

CREATE TABLE IF NOT EXISTS event_conflicts
(
    event_id UUID,

    existing_content_hash FixedString(64),

    incoming_content_hash FixedString(64),

    incoming_event_json String,

    source_bucket String,

    source_object_key String,

    batch_id UUID,

    conflict_reason LowCardinality(String),

    resolution_status LowCardinality(String)
        DEFAULT 'unresolved',

    detected_at DateTime64(6, 'UTC')
        DEFAULT now64(6),

    resolved_at Nullable(DateTime64(6, 'UTC')),

    resolution_note String DEFAULT '',

    version UInt64,

    CONSTRAINT conflict_hashes_different
        CHECK
            existing_content_hash
            != incoming_content_hash,

    CONSTRAINT conflict_existing_hash_valid
        CHECK match(
            existing_content_hash,
            '^[0-9a-f]{64}$'
        ),

    CONSTRAINT conflict_incoming_hash_valid
        CHECK match(
            incoming_content_hash,
            '^[0-9a-f]{64}$'
        ),

    CONSTRAINT conflict_json_valid
        CHECK isValidJSON(incoming_event_json),

    CONSTRAINT conflict_status_valid
        CHECK resolution_status IN
        (
            'unresolved',
            'ignored',
            'resolved'
        ),

    CONSTRAINT conflict_resolution_valid
        CHECK
        (
            (
                resolution_status = 'unresolved'
                AND isNull(resolved_at)
            )
            OR
            (
                resolution_status IN
                (
                    'ignored',
                    'resolved'
                )
                AND isNotNull(resolved_at)
            )
        ),

    CONSTRAINT conflict_version_valid
        CHECK version > 0
)
ENGINE = ReplacingMergeTree(version)
ORDER BY
(
    event_id,
    existing_content_hash,
    incoming_content_hash
);


-- ============================================================
-- 6. FACT ORDERS
--
-- Complete order snapshot reconstructed from observed events.
--
-- No fabricated cancellation, refund or failure states.
--
-- version must increase for each newer business snapshot.
-- ============================================================

CREATE TABLE IF NOT EXISTS fact_orders
(
    order_id String,

    customer_id String,

    customer_unique_id Nullable(String),

    customer_city Nullable(String),

    customer_state Nullable(String),

    order_created_at Nullable(DateTime64(6, 'UTC')),

    order_approved_at Nullable(DateTime64(6, 'UTC')),

    estimated_delivery_at Nullable(DateTime64(6, 'UTC')),

    created_event_id Nullable(UUID),

    approved_event_id Nullable(UUID),

    has_order_created UInt8 DEFAULT 0,

    has_order_approved UInt8 DEFAULT 0,

    batch_id UUID,

    version UInt64,

    updated_at DateTime64(6, 'UTC')
        DEFAULT now64(6),

    CONSTRAINT fact_order_id_valid
        CHECK length(order_id) BETWEEN 1 AND 128,

    CONSTRAINT fact_customer_id_valid
        CHECK length(customer_id) BETWEEN 1 AND 128,

    CONSTRAINT fact_order_created_flag_valid
        CHECK has_order_created IN (0, 1),

    CONSTRAINT fact_order_approved_flag_valid
        CHECK has_order_approved IN (0, 1),

    CONSTRAINT fact_order_created_state_valid
        CHECK
        (
            (
                has_order_created = 0
                AND isNull(order_created_at)
                AND isNull(created_event_id)
            )
            OR
            (
                has_order_created = 1
                AND isNotNull(order_created_at)
                AND isNotNull(created_event_id)
                AND isNotNull(customer_unique_id)
                AND isNotNull(customer_city)
                AND isNotNull(customer_state)
            )
        ),

    CONSTRAINT fact_order_approved_state_valid
        CHECK
        (
            (
                has_order_approved = 0
                AND isNull(order_approved_at)
                AND isNull(approved_event_id)
            )
            OR
            (
                has_order_approved = 1
                AND isNotNull(order_approved_at)
                AND isNotNull(approved_event_id)
            )
        ),

    CONSTRAINT fact_order_state_valid
        CHECK
            isNull(customer_state)
            OR match(
                ifNull(customer_state, ''),
                '^[A-Z]{2}$'
            ),

    CONSTRAINT fact_order_version_valid
        CHECK version > 0
)
ENGINE = ReplacingMergeTree(version)
ORDER BY order_id;


-- ============================================================
-- 7. FACT ORDER ITEMS
--
-- Business identity:
--     order_id + order_item_id
--
-- GMV excludes freight.
-- ============================================================

CREATE TABLE IF NOT EXISTS fact_order_items
(
    order_id String,

    order_item_id UInt32,

    product_id String,

    seller_id String,

    product_category_name Nullable(String),

    price Decimal(18, 2),

    freight_value Decimal(18, 2),

    order_created_at DateTime64(6, 'UTC'),

    source_event_id UUID,

    batch_id UUID,

    version UInt64,

    updated_at DateTime64(6, 'UTC')
        DEFAULT now64(6),

    CONSTRAINT fact_item_id_valid
        CHECK order_item_id
            BETWEEN 1 AND 2147483647,

    CONSTRAINT fact_item_price_valid
        CHECK price BETWEEN
            toDecimal64('0.00', 2)
            AND toDecimal64('999999999999.99', 2),

    CONSTRAINT fact_item_freight_valid
        CHECK freight_value BETWEEN
            toDecimal64('0.00', 2)
            AND toDecimal64('999999999999.99', 2),

    CONSTRAINT fact_item_product_valid
        CHECK length(product_id) BETWEEN 1 AND 128,

    CONSTRAINT fact_item_seller_valid
        CHECK length(seller_id) BETWEEN 1 AND 128,

    CONSTRAINT fact_item_version_valid
        CHECK version > 0
)
ENGINE = ReplacingMergeTree(version)
ORDER BY
(
    order_id,
    order_item_id
);


-- ============================================================
-- 8. FACT PAYMENTS
--
-- Business identity:
--     order_id + payment_sequential
--
-- Payment timestamp is an approval-time proxy.
-- ============================================================

CREATE TABLE IF NOT EXISTS fact_payments
(
    order_id String,

    payment_sequential UInt32,

    payment_type LowCardinality(String),

    payment_installments UInt32,

    payment_value Decimal(18, 2),

    payment_event_time DateTime64(6, 'UTC'),

    timestamp_source LowCardinality(String)
        DEFAULT 'order_approved_at',

    timestamp_is_proxy UInt8 DEFAULT 1,

    source_event_id UUID,

    batch_id UUID,

    version UInt64,

    updated_at DateTime64(6, 'UTC')
        DEFAULT now64(6),

    CONSTRAINT fact_payment_sequence_valid
        CHECK payment_sequential
            BETWEEN 1 AND 2147483647,

    CONSTRAINT fact_payment_installments_valid
        CHECK payment_installments <= 2147483647,

    CONSTRAINT fact_payment_value_valid
        CHECK payment_value BETWEEN
            toDecimal64('0.00', 2)
            AND toDecimal64('999999999999.99', 2),

    CONSTRAINT fact_payment_source_valid
        CHECK timestamp_source = 'order_approved_at',

    CONSTRAINT fact_payment_proxy_valid
        CHECK timestamp_is_proxy = 1,

    CONSTRAINT fact_payment_version_valid
        CHECK version > 0
)
ENGINE = ReplacingMergeTree(version)
ORDER BY
(
    order_id,
    payment_sequential
);


-- ============================================================
-- 9. FACT DELIVERIES
--
-- One delivery lifecycle snapshot per order.
-- ============================================================

CREATE TABLE IF NOT EXISTS fact_deliveries
(
    order_id String,

    dispatched_at Nullable(DateTime64(6, 'UTC')),

    completed_at Nullable(DateTime64(6, 'UTC')),

    estimated_delivery_at Nullable(DateTime64(6, 'UTC')),

    dispatched_event_id Nullable(UUID),

    completed_event_id Nullable(UUID),

    batch_id UUID,

    version UInt64,

    updated_at DateTime64(6, 'UTC')
        DEFAULT now64(6),

    CONSTRAINT fact_delivery_dispatch_valid
        CHECK
        (
            (
                isNull(dispatched_at)
                AND isNull(dispatched_event_id)
            )
            OR
            (
                isNotNull(dispatched_at)
                AND isNotNull(dispatched_event_id)
            )
        ),

    CONSTRAINT fact_delivery_completion_valid
        CHECK
        (
            (
                isNull(completed_at)
                AND isNull(completed_event_id)
            )
            OR
            (
                isNotNull(completed_at)
                AND isNotNull(completed_event_id)
            )
        ),

    CONSTRAINT fact_delivery_observation_valid
        CHECK
            isNotNull(dispatched_at)
            OR isNotNull(completed_at),

    CONSTRAINT fact_delivery_version_valid
        CHECK version > 0
)
ENGINE = ReplacingMergeTree(version)
ORDER BY order_id;


-- ============================================================
-- 10. VIEW - EVENT IDENTITY SUMMARY
--
-- Group by deterministic event identity.
--
-- One content variant:
--     Valid logical event.
--
-- More than one content variant:
--     Conflicting logical event.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_event_identity_summary AS

SELECT

    event_id,

    count() AS physical_row_count,

    uniqExact(business_content_hash)
        AS content_variant_count,

    min(ingested_at)
        AS first_ingested_at,

    max(ingested_at)
        AS last_ingested_at

FROM raw_events

GROUP BY event_id;


-- ============================================================
-- 11. VIEW - CANONICAL EVENTS
--
-- Only event identities with exactly one business
-- content variant are eligible for canonicalization.
--
-- Duplicate rows are reduced to one logical event.
--
-- Conflicting identities are excluded.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_canonical_events AS

SELECT

    event_id,

    tupleElement(event_data, 1)
        AS event_type,

    tupleElement(event_data, 2)
        AS event_time,

    tupleElement(event_data, 3)
        AS producer_time,

    tupleElement(event_data, 4)
        AS schema_version,

    tupleElement(event_data, 5)
        AS order_id,

    tupleElement(event_data, 6)
        AS customer_id,

    tupleElement(event_data, 7)
        AS payload_json,

    tupleElement(event_data, 8)
        AS raw_event_json,

    tupleElement(event_data, 9)
        AS business_content_hash,

    tupleElement(event_data, 10)
        AS kafka_topic,

    tupleElement(event_data, 11)
        AS kafka_partition,

    tupleElement(event_data, 12)
        AS kafka_offset,

    tupleElement(event_data, 13)
        AS source_bucket,

    tupleElement(event_data, 14)
        AS source_object_key,

    tupleElement(event_data, 15)
        AS batch_id,

    physical_row_count

FROM
(
    SELECT

        event_id,

        count() AS physical_row_count,

        argMin(
            tuple(
                event_type,
                event_time,
                producer_time,
                schema_version,
                order_id,
                customer_id,
                payload_json,
                raw_event_json,
                business_content_hash,
                kafka_topic,
                kafka_partition,
                kafka_offset,
                source_bucket,
                source_object_key,
                batch_id
            ),
            tuple(
                ingested_at,
                source_bucket,
                source_object_key,
                kafka_topic,
                kafka_partition,
                kafka_offset,
                producer_time,
                raw_event_json,
                batch_id
            )
        ) AS event_data

    FROM raw_events

    GROUP BY event_id

    HAVING
        uniqExact(business_content_hash) = 1
);


-- ============================================================
-- 12. VIEW - CONFLICTING EVENTS
-- ============================================================

CREATE VIEW IF NOT EXISTS v_conflicting_events AS

SELECT

    event_id,

    count() AS physical_row_count,

    uniqExact(business_content_hash)
        AS content_variant_count,

    groupUniqArray(business_content_hash)
        AS content_hashes,

    groupUniqArray(order_id)
        AS affected_order_ids,

    min(ingested_at)
        AS first_ingested_at,

    max(ingested_at)
        AS last_ingested_at

FROM raw_events

GROUP BY event_id

HAVING
    uniqExact(business_content_hash) > 1;


-- ============================================================
-- 13. VIEW - CURRENT BATCH RUN STATUS
-- ============================================================

CREATE VIEW IF NOT EXISTS v_batch_runs AS

SELECT *

FROM batch_runs FINAL;


-- ============================================================
-- 14. VIEW - CANONICAL ORDERS
--
-- FINAL applies ReplacingMergeTree replacement
-- at query time.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_orders AS

SELECT *

FROM fact_orders FINAL;


-- ============================================================
-- 15. VIEW - CANONICAL ORDER ITEMS
-- ============================================================

CREATE VIEW IF NOT EXISTS v_order_items AS

SELECT *

FROM fact_order_items FINAL;


-- ============================================================
-- 16. VIEW - CANONICAL PAYMENTS
-- ============================================================

CREATE VIEW IF NOT EXISTS v_payments AS

SELECT *

FROM fact_payments FINAL;


-- ============================================================
-- 17. VIEW - CANONICAL DELIVERIES
-- ============================================================

CREATE VIEW IF NOT EXISTS v_deliveries AS

SELECT *

FROM fact_deliveries FINAL;


-- ============================================================
-- 18. VIEW - ORDER FINANCIALS
--
-- Aggregate items and payments independently
-- before joining.
--
-- Prevent many-to-many monetary inflation.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_order_financials AS

WITH

item_totals AS
(
    SELECT

        order_id,

        count() AS order_item_count,

        sum(
            toDecimal128(price, 2)
        ) AS gmv,

        sum(
            toDecimal128(freight_value, 2)
        ) AS freight_value

    FROM v_order_items

    GROUP BY order_id
),

payment_totals AS
(
    SELECT

        order_id,

        count() AS payment_record_count,

        sum(
            toDecimal128(payment_value, 2)
        ) AS payment_total

    FROM v_payments

    GROUP BY order_id
)

SELECT

    o.order_id AS order_id,

    o.customer_id AS customer_id,

    o.order_created_at AS order_created_at,

    o.customer_state AS customer_state,

    o.customer_city AS customer_city,

    o.has_order_created AS has_order_created,

    o.has_order_approved AS has_order_approved,

    coalesce(
        i.order_item_count,
        toUInt64(0)
    ) AS order_item_count,

    coalesce(
        i.gmv,
        toDecimal128('0.00', 2)
    ) AS gmv,

    coalesce(
        i.freight_value,
        toDecimal128('0.00', 2)
    ) AS freight_value,

    coalesce(
        i.gmv,
        toDecimal128('0.00', 2)
    )
    +
    coalesce(
        i.freight_value,
        toDecimal128('0.00', 2)
    ) AS order_value,

    coalesce(
        p.payment_record_count,
        toUInt64(0)
    ) AS payment_record_count,

    coalesce(
        p.payment_total,
        toDecimal128('0.00', 2)
    ) AS payment_total,

    toUInt8(
        coalesce(
            p.payment_record_count,
            toUInt64(0)
        ) > 0
    ) AS has_payment_record

FROM v_orders AS o

LEFT JOIN item_totals AS i
    ON o.order_id = i.order_id

LEFT JOIN payment_totals AS p
    ON o.order_id = p.order_id;


-- ============================================================
-- 19. VIEW - ORDER LIFECYCLE
-- ============================================================

CREATE VIEW IF NOT EXISTS v_order_lifecycle AS

SELECT

    o.order_id AS order_id,

    o.customer_id AS customer_id,

    o.customer_unique_id AS customer_unique_id,

    o.customer_state AS customer_state,

    o.customer_city AS customer_city,

    o.order_created_at AS order_created_at,

    o.order_approved_at AS order_approved_at,

    d.dispatched_at AS dispatched_at,

    d.completed_at AS completed_at,

    coalesce(
        d.estimated_delivery_at,
        o.estimated_delivery_at
    ) AS estimated_delivery_at,

    o.has_order_created AS has_order_created,

    o.has_order_approved AS has_order_approved,

    multiIf(

        isNotNull(d.completed_at),
        'delivery_completed',

        isNotNull(d.dispatched_at),
        'delivery_dispatched',

        o.has_order_approved = 1,
        'order_approved',

        o.has_order_created = 1,
        'order_created',

        'partial_observation'

    ) AS observed_lifecycle_state,

    toUInt8(
        o.has_order_created = 0
    ) AS is_partial_order

FROM v_orders AS o

LEFT JOIN v_deliveries AS d
    ON o.order_id = d.order_id;


-- ============================================================
-- 20. VIEW - DELIVERY PERFORMANCE
--
-- Negative durations are flagged as anomalies.
--
-- Deadline comparison follows the current SQLite
-- timestamp-based contract.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_delivery_performance AS

SELECT

    order_id,

    customer_state,

    customer_city,

    order_created_at,

    dispatched_at,

    completed_at,

    estimated_delivery_at,

    if(
        isNotNull(order_created_at)
        AND completed_at >= order_created_at,

        dateDiff(
            'microsecond',
            order_created_at,
            completed_at
        ) / 1000000.0,

        NULL
    ) AS delivery_duration_seconds,

    if(
        isNotNull(dispatched_at)
        AND completed_at >= dispatched_at,

        dateDiff(
            'microsecond',
            dispatched_at,
            completed_at
        ) / 1000000.0,

        NULL
    ) AS shipping_duration_seconds,

    if(
        isNull(estimated_delivery_at),

        NULL,

        toUInt8(
            completed_at > estimated_delivery_at
        )
    ) AS is_late_delivery,

    toUInt8(
        ifNull(
            completed_at < order_created_at,
            0
        )
        OR
        ifNull(
            completed_at < dispatched_at,
            0
        )
    ) AS has_timestamp_anomaly

FROM v_order_lifecycle

WHERE isNotNull(completed_at);


-- ============================================================
-- 21. VIEW - ONE MINUTE METRICS
--
-- Event-time contributions are independently derived
-- from canonical business facts.
--
-- Order GMV is assigned to order_created_at.
-- Payments are assigned to payment_event_time.
-- Delivery metrics are assigned to completed_at.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_metrics_1m AS

WITH contributions AS
(
    -- Order creation and order financial contribution

    SELECT

        toStartOfMinute(
            assumeNotNull(order_created_at)
        ) AS window_start,

        toUInt64(1)
            AS order_created_count,

        toUInt64(0)
            AS order_approved_count,

        order_item_count,

        toUInt64(0)
            AS payment_record_count,

        toUInt64(0)
            AS delivery_dispatched_count,

        toUInt64(0)
            AS delivery_completed_count,

        toUInt64(0)
            AS delivery_with_estimate_count,

        toUInt64(0)
            AS late_delivery_count,

        toDecimal128(gmv, 2)
            AS gmv,

        toDecimal128(freight_value, 2)
            AS freight_value,

        toDecimal128('0.00', 2)
            AS payment_total

    FROM v_order_financials

    WHERE
        has_order_created = 1
        AND isNotNull(order_created_at)


    UNION ALL


    -- Order approval contribution

    SELECT

        toStartOfMinute(
            assumeNotNull(order_approved_at)
        ),

        toUInt64(0),

        toUInt64(1),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toDecimal128('0.00', 2),

        toDecimal128('0.00', 2),

        toDecimal128('0.00', 2)

    FROM v_orders

    WHERE
        has_order_approved = 1
        AND isNotNull(order_approved_at)


    UNION ALL


    -- Payment contribution

    SELECT

        toStartOfMinute(payment_event_time),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(1),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toDecimal128('0.00', 2),

        toDecimal128('0.00', 2),

        toDecimal128(payment_value, 2)

    FROM v_payments


    UNION ALL


    -- Delivery dispatch contribution

    SELECT

        toStartOfMinute(
            assumeNotNull(dispatched_at)
        ),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(1),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toDecimal128('0.00', 2),

        toDecimal128('0.00', 2),

        toDecimal128('0.00', 2)

    FROM v_deliveries

    WHERE isNotNull(dispatched_at)


    UNION ALL


    -- Delivery completion contribution

    SELECT

        toStartOfMinute(
            assumeNotNull(completed_at)
        ),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(0),

        toUInt64(1),

        toUInt64(
            isNotNull(estimated_delivery_at)
        ),

        toUInt64(
            ifNull(is_late_delivery, 0)
        ),

        toDecimal128('0.00', 2),

        toDecimal128('0.00', 2),

        toDecimal128('0.00', 2)

    FROM v_delivery_performance
),

aggregated AS
(
    SELECT

        window_start,

        sum(order_created_count)
            AS order_created_count,

        sum(order_approved_count)
            AS order_approved_count,

        sum(order_item_count)
            AS order_item_count,

        sum(payment_record_count)
            AS payment_record_count,

        sum(delivery_dispatched_count)
            AS delivery_dispatched_count,

        sum(delivery_completed_count)
            AS delivery_completed_count,

        sum(delivery_with_estimate_count)
            AS delivery_with_estimate_count,

        sum(late_delivery_count)
            AS late_delivery_count,

        sum(gmv)
            AS gmv,

        sum(freight_value)
            AS freight_value,

        sum(payment_total)
            AS payment_total

    FROM contributions

    GROUP BY window_start
)

SELECT

    window_start,

    toUnixTimestamp(window_start)
        AS window_start_epoch,

    order_created_count,

    order_approved_count,

    order_item_count,

    payment_record_count,

    delivery_dispatched_count,

    delivery_completed_count,

    delivery_with_estimate_count,

    late_delivery_count,

    gmv,

    freight_value,

    gmv + freight_value
        AS order_value,

    payment_total,

    if(
        order_created_count > 0,

        toFloat64(gmv)
        / nullIf(order_created_count, 0),

        NULL
    ) AS aov,

    if(
        delivery_with_estimate_count > 0,

        toFloat64(late_delivery_count)
        / nullIf(delivery_with_estimate_count, 0),

        NULL
    ) AS late_delivery_rate

FROM aggregated;


-- ============================================================
-- 22. VIEW - FIVE MINUTE METRICS
--
-- Fixed tumbling windows.
-- Ratios are recalculated from additive metrics.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_metrics_5m AS
SELECT
    a.bucket_start AS bucket_start,
    toUnixTimestamp(a.bucket_start) AS window_start_epoch,
    a.order_created_count AS order_created_count,
    a.order_approved_count AS order_approved_count,
    a.order_item_count AS order_item_count,
    a.payment_record_count AS payment_record_count,
    a.delivery_dispatched_count AS delivery_dispatched_count,
    a.delivery_completed_count AS delivery_completed_count,
    a.delivery_with_estimate_count AS delivery_with_estimate_count,
    a.late_delivery_count AS late_delivery_count,
    a.gmv AS gmv,
    a.freight_value AS freight_value,
    a.order_value AS order_value,
    a.payment_total AS payment_total,
    toFloat64(a.gmv) / nullIf(a.order_created_count, 0) AS aov,
    toFloat64(a.late_delivery_count) / nullIf(a.delivery_with_estimate_count, 0) AS late_delivery_rate
FROM
(
    SELECT
        toStartOfFiveMinutes(m.window_start) AS bucket_start,
        sum(m.order_created_count) AS order_created_count,
        sum(m.order_approved_count) AS order_approved_count,
        sum(m.order_item_count) AS order_item_count,
        sum(m.payment_record_count) AS payment_record_count,
        sum(m.delivery_dispatched_count) AS delivery_dispatched_count,
        sum(m.delivery_completed_count) AS delivery_completed_count,
        sum(m.delivery_with_estimate_count) AS delivery_with_estimate_count,
        sum(m.late_delivery_count) AS late_delivery_count,
        sum(m.gmv) AS gmv,
        sum(m.freight_value) AS freight_value,
        sum(m.order_value) AS order_value,
        sum(m.payment_total) AS payment_total
    FROM v_metrics_1m AS m
    GROUP BY bucket_start
) AS a;


-- ============================================================
-- 23. VIEW - DAILY METRICS
--
-- UTC calendar days.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_metrics_daily AS
SELECT
    a.metric_date AS metric_date,
    a.order_created_count AS order_created_count,
    a.order_approved_count AS order_approved_count,
    a.order_item_count AS order_item_count,
    a.payment_record_count AS payment_record_count,
    a.delivery_dispatched_count AS delivery_dispatched_count,
    a.delivery_completed_count AS delivery_completed_count,
    a.delivery_with_estimate_count AS delivery_with_estimate_count,
    a.late_delivery_count AS late_delivery_count,
    a.gmv AS gmv,
    a.freight_value AS freight_value,
    a.order_value AS order_value,
    a.payment_total AS payment_total,
    toFloat64(a.gmv) / nullIf(a.order_created_count, 0) AS aov,
    toFloat64(a.late_delivery_count) / nullIf(a.delivery_with_estimate_count, 0) AS late_delivery_rate
FROM
(
    SELECT
        toDate(m.window_start) AS metric_date,
        sum(m.order_created_count) AS order_created_count,
        sum(m.order_approved_count) AS order_approved_count,
        sum(m.order_item_count) AS order_item_count,
        sum(m.payment_record_count) AS payment_record_count,
        sum(m.delivery_dispatched_count) AS delivery_dispatched_count,
        sum(m.delivery_completed_count) AS delivery_completed_count,
        sum(m.delivery_with_estimate_count) AS delivery_with_estimate_count,
        sum(m.late_delivery_count) AS late_delivery_count,
        sum(m.gmv) AS gmv,
        sum(m.freight_value) AS freight_value,
        sum(m.order_value) AS order_value,
        sum(m.payment_total) AS payment_total
    FROM v_metrics_1m AS m
    GROUP BY metric_date
) AS a;


-- ============================================================
-- 24. VIEW - WEEKLY METRICS
--
-- Week starts on Monday.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_metrics_weekly AS
SELECT
    a.week_start AS week_start,
    a.order_created_count AS order_created_count,
    a.order_approved_count AS order_approved_count,
    a.order_item_count AS order_item_count,
    a.payment_record_count AS payment_record_count,
    a.delivery_dispatched_count AS delivery_dispatched_count,
    a.delivery_completed_count AS delivery_completed_count,
    a.delivery_with_estimate_count AS delivery_with_estimate_count,
    a.late_delivery_count AS late_delivery_count,
    a.gmv AS gmv,
    a.freight_value AS freight_value,
    a.order_value AS order_value,
    a.payment_total AS payment_total,
    toFloat64(a.gmv) / nullIf(a.order_created_count, 0) AS aov,
    toFloat64(a.late_delivery_count) / nullIf(a.delivery_with_estimate_count, 0) AS late_delivery_rate
FROM
(
    SELECT
        toMonday(m.metric_date) AS week_start,
        sum(m.order_created_count) AS order_created_count,
        sum(m.order_approved_count) AS order_approved_count,
        sum(m.order_item_count) AS order_item_count,
        sum(m.payment_record_count) AS payment_record_count,
        sum(m.delivery_dispatched_count) AS delivery_dispatched_count,
        sum(m.delivery_completed_count) AS delivery_completed_count,
        sum(m.delivery_with_estimate_count) AS delivery_with_estimate_count,
        sum(m.late_delivery_count) AS late_delivery_count,
        sum(m.gmv) AS gmv,
        sum(m.freight_value) AS freight_value,
        sum(m.order_value) AS order_value,
        sum(m.payment_total) AS payment_total
    FROM v_metrics_daily AS m
    GROUP BY week_start
) AS a;


-- ============================================================
-- 25. VIEW - CATEGORY REVENUE
--
-- Item-level GMV grouped by event-time minute.
--
-- Unknown category uses the same reserved key as SQLite.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_category_revenue AS
SELECT
    a.minute_bucket AS window_start,
    toUnixTimestamp(a.minute_bucket) AS window_start_epoch,
    a.category AS category_key,
    a.item_count AS order_item_count,
    a.total_price AS gmv,
    a.total_freight AS freight_value,
    a.total_price + a.total_freight AS order_value
FROM
(
    SELECT
        toStartOfMinute(i.order_created_at) AS minute_bucket,
        ifNull(i.product_category_name, '__unknown__') AS category,
        count() AS item_count,
        sum(toDecimal128(i.price, 2)) AS total_price,
        sum(toDecimal128(i.freight_value, 2)) AS total_freight
    FROM v_order_items AS i
    GROUP BY minute_bucket, category
) AS a;


-- ============================================================
-- 26. VIEW - REGION REVENUE
--
-- Customer geography, not seller geography.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_region_revenue AS
SELECT
    a.minute_bucket AS window_start,
    toUnixTimestamp(a.minute_bucket) AS window_start_epoch,
    a.region_state AS customer_state,
    a.region_city AS customer_city,
    a.created_count AS order_created_count,
    a.item_count AS order_item_count,
    a.total_gmv AS gmv,
    a.total_freight AS freight_value,
    a.total_value AS order_value
FROM
(
    SELECT
        toStartOfMinute(assumeNotNull(f.order_created_at)) AS minute_bucket,
        f.customer_state AS region_state,
        f.customer_city AS region_city,
        count() AS created_count,
        sum(f.order_item_count) AS item_count,
        sum(f.gmv) AS total_gmv,
        sum(f.freight_value) AS total_freight,
        sum(f.order_value) AS total_value
    FROM v_order_financials AS f
    WHERE f.has_order_created = 1
        AND isNotNull(f.order_created_at)
        AND isNotNull(f.customer_state)
        AND isNotNull(f.customer_city)
    GROUP BY minute_bucket, region_state, region_city
) AS a;


-- ============================================================
-- 27. VIEW - SELLER DELIVERY PERFORMANCE
--
-- Seller attribution is based on distinct order/seller pairs.
--
-- Multiple items from the same seller must not multiply
-- the delivery count.
--
-- Multi-seller orders contribute once to each seller.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_seller_delivery_performance AS
WITH seller_orders AS
(
    SELECT DISTINCT order_id, seller_id
    FROM v_order_items
)
SELECT
    a.seller_key AS seller_id,
    a.completed_date AS delivery_date,
    a.delivered_count AS delivered_order_count,
    a.estimated_count AS delivery_with_estimate_count,
    a.late_count AS late_delivery_count,
    a.mean_delivery_seconds AS avg_delivery_duration_seconds,
    a.mean_shipping_seconds AS avg_shipping_duration_seconds,
    a.anomaly_count AS timestamp_anomaly_count,
    toFloat64(a.late_count) / nullIf(a.estimated_count, 0) AS late_delivery_rate
FROM
(
    SELECT
        s.seller_id AS seller_key,
        toDate(assumeNotNull(d.completed_at)) AS completed_date,
        count() AS delivered_count,
        countIf(isNotNull(d.estimated_delivery_at)) AS estimated_count,
        countIf(ifNull(d.is_late_delivery, 0) = 1) AS late_count,
        avgOrNull(d.delivery_duration_seconds) AS mean_delivery_seconds,
        avgOrNull(d.shipping_duration_seconds) AS mean_shipping_seconds,
        countIf(d.has_timestamp_anomaly = 1) AS anomaly_count
    FROM seller_orders AS s
    INNER JOIN v_delivery_performance AS d ON s.order_id = d.order_id
    GROUP BY seller_key, completed_date
) AS a;


-- ============================================================
-- END OF CLICKHOUSE SCHEMA V1.0.0
-- ============================================================