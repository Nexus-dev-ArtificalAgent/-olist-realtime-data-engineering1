-- ============================================================
-- OLIST REALTIME PROJECT
--
-- Module   : SQLite Serving Store
-- File     : sqlite/init.sql
-- Version  : 1.1.0
-- Phase    : 05.1 - Database Schema
--
-- Database : SQLite >= 3.37.0
-- Layer    : Speed Layer
--
-- Design principles:
--   - Event-level idempotency
--   - Atomic business state updates
--   - Exact monetary representation
--   - Out-of-order event support
--   - Single writer / multiple readers
--   - Non-destructive initialization
--   - Storage-level data integrity
-- ============================================================


-- ============================================================
-- 1. DATABASE CONFIGURATION
-- ============================================================

PRAGMA journal_mode = WAL;

PRAGMA synchronous = FULL;

PRAGMA foreign_keys = ON;

PRAGMA busy_timeout = 5000;


-- ============================================================
-- 2. BEGIN SCHEMA TRANSACTION
-- ============================================================

BEGIN IMMEDIATE;


-- ============================================================
-- 3. SCHEMA METADATA
-- ============================================================

CREATE TABLE IF NOT EXISTS schema_metadata (

    metadata_key TEXT NOT NULL PRIMARY KEY,

    metadata_value TEXT NOT NULL,

    created_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    updated_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    )

) STRICT;


INSERT INTO schema_metadata (
    metadata_key,
    metadata_value
)
VALUES
    ('schema_version', '1.1.0'),
    ('database_role', 'speed_serving_store'),
    ('event_schema_version', '1.0.0'),
    ('monetary_unit', 'centavos'),
    ('currency', 'BRL'),
    ('timestamp_standard', 'UTC'),
    ('aggregation_granularity_seconds', '60')
ON CONFLICT(metadata_key) DO NOTHING;


-- ============================================================
-- 4. PROCESSED EVENTS
--
-- Event ledger and deduplication registry.
--
-- The analytics consumer must insert the event ledger
-- and update business state in the same transaction.
-- ============================================================

CREATE TABLE IF NOT EXISTS processed_events (

    event_id TEXT NOT NULL PRIMARY KEY,

    event_type TEXT NOT NULL,

    order_id TEXT NOT NULL,

    event_time TEXT NOT NULL,

    producer_time TEXT NOT NULL,

    schema_version TEXT NOT NULL,

    business_content_hash TEXT NOT NULL,

    kafka_topic TEXT NOT NULL,

    kafka_partition INTEGER NOT NULL,

    kafka_offset INTEGER NOT NULL,

    processed_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    CHECK (
        length(event_id) = 36
    ),

    CHECK (
        event_type IN (
            'order.created',
            'order.approved',
            'payment.recorded',
            'delivery.dispatched',
            'delivery.completed'
        )
    ),

    CHECK (
        length(order_id) BETWEEN 1 AND 128
    ),

    CHECK (
        length(business_content_hash) = 64
        AND business_content_hash
            NOT GLOB '*[^0-9a-f]*'
    ),

    CHECK (
        kafka_partition >= 0
    ),

    CHECK (
        kafka_offset >= 0
    ),

    CHECK (
        (
            event_type IN (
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
            event_type IN (
                'delivery.dispatched',
                'delivery.completed'
            )
            AND kafka_topic = 'delivery-events'
        )
    ),

    UNIQUE (
        kafka_topic,
        kafka_partition,
        kafka_offset
    )

) STRICT;


CREATE INDEX IF NOT EXISTS
    idx_processed_events_order_id

ON processed_events (
    order_id
);


CREATE INDEX IF NOT EXISTS
    idx_processed_events_event_time

ON processed_events (
    event_time
);


CREATE INDEX IF NOT EXISTS
    idx_processed_events_type_time

ON processed_events (
    event_type,
    event_time
);


-- ============================================================
-- 5. EVENT CONFLICTS
--
-- Same event_id with different business content.
--
-- Conflicts must not update business state or metrics.
-- ============================================================

CREATE TABLE IF NOT EXISTS event_conflicts (

    conflict_id INTEGER PRIMARY KEY,

    event_id TEXT NOT NULL,

    existing_content_hash TEXT NOT NULL,

    incoming_content_hash TEXT NOT NULL,

    incoming_event_json TEXT NOT NULL,

    kafka_topic TEXT NOT NULL,

    kafka_partition INTEGER NOT NULL,

    kafka_offset INTEGER NOT NULL,

    conflict_reason TEXT NOT NULL,

    detected_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    resolution_status TEXT NOT NULL
        DEFAULT 'unresolved',

    resolved_at TEXT,

    resolution_note TEXT,

    FOREIGN KEY (event_id)
        REFERENCES processed_events(event_id)
        ON DELETE RESTRICT,

    CHECK (
        length(existing_content_hash) = 64
        AND existing_content_hash
            NOT GLOB '*[^0-9a-f]*'
    ),

    CHECK (
        length(incoming_content_hash) = 64
        AND incoming_content_hash
            NOT GLOB '*[^0-9a-f]*'
    ),

    CHECK (
        existing_content_hash
        <> incoming_content_hash
    ),

    CHECK (
        kafka_partition >= 0
    ),

    CHECK (
        kafka_offset >= 0
    ),

    CHECK (
        resolution_status IN (
            'unresolved',
            'ignored',
            'resolved'
        )
    ),

    CHECK (
        (
            resolution_status = 'unresolved'
            AND resolved_at IS NULL
        )
        OR
        (
            resolution_status IN (
                'ignored',
                'resolved'
            )
            AND resolved_at IS NOT NULL
        )
    ),

    UNIQUE (
        kafka_topic,
        kafka_partition,
        kafka_offset
    )

) STRICT;


CREATE INDEX IF NOT EXISTS
    idx_event_conflicts_event_id

ON event_conflicts (
    event_id
);


CREATE INDEX IF NOT EXISTS
    idx_event_conflicts_status

ON event_conflicts (
    resolution_status,
    detected_at
);


-- ============================================================
-- 6. ORDERS
--
-- Supports placeholder rows when payment or delivery events
-- arrive before order.created.
--
-- Lifecycle timestamps represent observed events only.
-- ============================================================

CREATE TABLE IF NOT EXISTS orders (

    order_id TEXT NOT NULL PRIMARY KEY,

    customer_id TEXT NOT NULL,

    customer_unique_id TEXT,

    customer_city TEXT,

    customer_state TEXT,

    order_created_at TEXT,

    order_approved_at TEXT,

    estimated_delivery_at TEXT,

    created_event_id TEXT UNIQUE,

    approved_event_id TEXT UNIQUE,

    has_order_created INTEGER NOT NULL DEFAULT 0,

    has_order_approved INTEGER NOT NULL DEFAULT 0,

    first_seen_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    updated_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    FOREIGN KEY (created_event_id)
        REFERENCES processed_events(event_id)
        ON DELETE RESTRICT,

    FOREIGN KEY (approved_event_id)
        REFERENCES processed_events(event_id)
        ON DELETE RESTRICT,

    CHECK (
        length(order_id) BETWEEN 1 AND 128
    ),

    CHECK (
        length(customer_id) BETWEEN 1 AND 128
    ),

    CHECK (
        customer_state IS NULL
        OR customer_state GLOB '[A-Z][A-Z]'
    ),

    CHECK (
        has_order_created IN (0, 1)
    ),

    CHECK (
        has_order_approved IN (0, 1)
    ),

    CHECK (
        (
            has_order_created = 0
            AND order_created_at IS NULL
            AND created_event_id IS NULL
        )
        OR
        (
            has_order_created = 1
            AND order_created_at IS NOT NULL
            AND created_event_id IS NOT NULL
            AND customer_unique_id IS NOT NULL
            AND customer_city IS NOT NULL
            AND customer_state IS NOT NULL
        )
    ),

    CHECK (
        (
            has_order_approved = 0
            AND order_approved_at IS NULL
            AND approved_event_id IS NULL
        )
        OR
        (
            has_order_approved = 1
            AND order_approved_at IS NOT NULL
            AND approved_event_id IS NOT NULL
        )
    )

) STRICT;


CREATE INDEX IF NOT EXISTS
    idx_orders_created_at

ON orders (
    order_created_at
);


CREATE INDEX IF NOT EXISTS
    idx_orders_customer_id

ON orders (
    customer_id
);


CREATE INDEX IF NOT EXISTS
    idx_orders_customer_unique_id

ON orders (
    customer_unique_id
);


CREATE INDEX IF NOT EXISTS
    idx_orders_region

ON orders (
    customer_state,
    customer_city
);


CREATE INDEX IF NOT EXISTS
    idx_orders_placeholder

ON orders (
    has_order_created
)

WHERE has_order_created = 0;


-- ============================================================
-- 7. ORDER ITEMS
--
-- One order can contain multiple products.
--
-- Monetary values are stored in integer centavos.
-- ============================================================

CREATE TABLE IF NOT EXISTS order_items (

    order_id TEXT NOT NULL,

    order_item_id INTEGER NOT NULL,

    product_id TEXT NOT NULL,

    seller_id TEXT NOT NULL,

    product_category_name TEXT,

    price_cents INTEGER NOT NULL,

    freight_cents INTEGER NOT NULL,

    source_event_id TEXT NOT NULL,

    created_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    PRIMARY KEY (
        order_id,
        order_item_id
    ),

    FOREIGN KEY (order_id)
        REFERENCES orders(order_id)
        ON DELETE RESTRICT,

    FOREIGN KEY (source_event_id)
        REFERENCES processed_events(event_id)
        ON DELETE RESTRICT,

    CHECK (
        order_item_id BETWEEN 1 AND 2147483647
    ),

    CHECK (
        price_cents BETWEEN 0 AND 99999999999999
    ),

    CHECK (
        freight_cents BETWEEN 0 AND 99999999999999
    ),

    CHECK (
        length(product_id) BETWEEN 1 AND 128
    ),

    CHECK (
        length(seller_id) BETWEEN 1 AND 128
    )

) STRICT;


CREATE INDEX IF NOT EXISTS
    idx_order_items_product_id

ON order_items (
    product_id
);


CREATE INDEX IF NOT EXISTS
    idx_order_items_seller_id

ON order_items (
    seller_id
);


CREATE INDEX IF NOT EXISTS
    idx_order_items_category

ON order_items (
    product_category_name
);


-- ============================================================
-- 8. PAYMENTS
--
-- Payment records are not independent payment confirmations.
--
-- event_time uses order_approved_at as a timestamp proxy.
-- ============================================================

CREATE TABLE IF NOT EXISTS payments (

    order_id TEXT NOT NULL,

    payment_sequential INTEGER NOT NULL,

    payment_type TEXT NOT NULL,

    payment_installments INTEGER NOT NULL,

    payment_value_cents INTEGER NOT NULL,

    payment_event_time TEXT NOT NULL,

    timestamp_source TEXT NOT NULL
        DEFAULT 'order_approved_at',

    timestamp_is_proxy INTEGER NOT NULL
        DEFAULT 1,

    source_event_id TEXT NOT NULL UNIQUE,

    created_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    PRIMARY KEY (
        order_id,
        payment_sequential
    ),

    FOREIGN KEY (order_id)
        REFERENCES orders(order_id)
        ON DELETE RESTRICT,

    FOREIGN KEY (source_event_id)
        REFERENCES processed_events(event_id)
        ON DELETE RESTRICT,

    CHECK (
        payment_sequential
        BETWEEN 1 AND 2147483647
    ),

    CHECK (
        payment_installments
        BETWEEN 0 AND 2147483647
    ),

    CHECK (
        payment_value_cents
        BETWEEN 0 AND 99999999999999
    ),

    CHECK (
        timestamp_source = 'order_approved_at'
    ),

    CHECK (
        timestamp_is_proxy = 1
    )

) STRICT;


CREATE INDEX IF NOT EXISTS
    idx_payments_event_time

ON payments (
    payment_event_time
);


CREATE INDEX IF NOT EXISTS
    idx_payments_type

ON payments (
    payment_type
);


-- ============================================================
-- 9. DELIVERIES
--
-- Supports delivery.completed arriving before
-- delivery.dispatched or order.created.
-- ============================================================

CREATE TABLE IF NOT EXISTS deliveries (

    order_id TEXT NOT NULL PRIMARY KEY,

    dispatched_at TEXT,

    completed_at TEXT,

    estimated_delivery_at TEXT,

    dispatched_event_id TEXT UNIQUE,

    completed_event_id TEXT UNIQUE,

    updated_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    FOREIGN KEY (order_id)
        REFERENCES orders(order_id)
        ON DELETE RESTRICT,

    FOREIGN KEY (dispatched_event_id)
        REFERENCES processed_events(event_id)
        ON DELETE RESTRICT,

    FOREIGN KEY (completed_event_id)
        REFERENCES processed_events(event_id)
        ON DELETE RESTRICT,

    CHECK (
        (
            dispatched_at IS NULL
            AND dispatched_event_id IS NULL
        )
        OR
        (
            dispatched_at IS NOT NULL
            AND dispatched_event_id IS NOT NULL
        )
    ),

    CHECK (
        (
            completed_at IS NULL
            AND completed_event_id IS NULL
        )
        OR
        (
            completed_at IS NOT NULL
            AND completed_event_id IS NOT NULL
        )
    ),

    CHECK (
        dispatched_at IS NOT NULL
        OR completed_at IS NOT NULL
    )

) STRICT;


CREATE INDEX IF NOT EXISTS
    idx_deliveries_dispatched_at

ON deliveries (
    dispatched_at
);


CREATE INDEX IF NOT EXISTS
    idx_deliveries_completed_at

ON deliveries (
    completed_at
);


-- ============================================================
-- 10. REALTIME METRICS - ONE MINUTE
--
-- Fixed event-time windows.
--
-- window_start is Unix epoch seconds aligned to 60 seconds.
--
-- Each event contributes to its own event-time window.
-- ============================================================

CREATE TABLE IF NOT EXISTS metrics_1m (

    window_start INTEGER NOT NULL PRIMARY KEY,

    order_created_count INTEGER NOT NULL DEFAULT 0,

    order_approved_count INTEGER NOT NULL DEFAULT 0,

    order_item_count INTEGER NOT NULL DEFAULT 0,

    payment_record_count INTEGER NOT NULL DEFAULT 0,

    delivery_dispatched_count INTEGER NOT NULL DEFAULT 0,

    delivery_completed_count INTEGER NOT NULL DEFAULT 0,

    delivery_with_estimate_count INTEGER NOT NULL DEFAULT 0,

    late_delivery_count INTEGER NOT NULL DEFAULT 0,

    gmv_cents INTEGER NOT NULL DEFAULT 0,

    freight_cents INTEGER NOT NULL DEFAULT 0,

    payment_total_cents INTEGER NOT NULL DEFAULT 0,

    updated_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    CHECK (
        window_start >= 0
        AND window_start % 60 = 0
    ),

    CHECK (
        order_created_count >= 0
    ),

    CHECK (
        order_approved_count >= 0
    ),

    CHECK (
        order_item_count >= 0
    ),

    CHECK (
        payment_record_count >= 0
    ),

    CHECK (
        delivery_dispatched_count >= 0
    ),

    CHECK (
        delivery_completed_count >= 0
    ),

    CHECK (
        delivery_with_estimate_count >= 0
        AND delivery_with_estimate_count
            <= delivery_completed_count
    ),

    CHECK (
        late_delivery_count >= 0
        AND late_delivery_count
            <= delivery_with_estimate_count
    ),

    CHECK (
        gmv_cents >= 0
    ),

    CHECK (
        freight_cents >= 0
    ),

    CHECK (
        payment_total_cents >= 0
    )

) STRICT;


-- ============================================================
-- 11. CATEGORY METRICS - ONE MINUTE
--
-- Category revenue is based on order item prices.
--
-- Unknown categories use the reserved key '__unknown__'.
-- ============================================================

CREATE TABLE IF NOT EXISTS category_metrics_1m (

    window_start INTEGER NOT NULL,

    category_key TEXT NOT NULL,

    order_item_count INTEGER NOT NULL DEFAULT 0,

    gmv_cents INTEGER NOT NULL DEFAULT 0,

    freight_cents INTEGER NOT NULL DEFAULT 0,

    updated_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    PRIMARY KEY (
        window_start,
        category_key
    ),

    FOREIGN KEY (window_start)
        REFERENCES metrics_1m(window_start)
        ON DELETE RESTRICT,

    CHECK (
        window_start >= 0
        AND window_start % 60 = 0
    ),

    CHECK (
        length(category_key) > 0
    ),

    CHECK (
        order_item_count >= 0
    ),

    CHECK (
        gmv_cents >= 0
    ),

    CHECK (
        freight_cents >= 0
    )

) STRICT;


CREATE INDEX IF NOT EXISTS
    idx_category_metrics_category_time

ON category_metrics_1m (
    category_key,
    window_start
);


-- ============================================================
-- 12. REGION METRICS - ONE MINUTE
--
-- Customer state and city are the revenue dimensions.
-- ============================================================

CREATE TABLE IF NOT EXISTS region_metrics_1m (

    window_start INTEGER NOT NULL,

    customer_state TEXT NOT NULL,

    customer_city TEXT NOT NULL,

    order_created_count INTEGER NOT NULL DEFAULT 0,

    order_item_count INTEGER NOT NULL DEFAULT 0,

    gmv_cents INTEGER NOT NULL DEFAULT 0,

    freight_cents INTEGER NOT NULL DEFAULT 0,

    updated_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    PRIMARY KEY (
        window_start,
        customer_state,
        customer_city
    ),

    FOREIGN KEY (window_start)
        REFERENCES metrics_1m(window_start)
        ON DELETE RESTRICT,

    CHECK (
        window_start >= 0
        AND window_start % 60 = 0
    ),

    CHECK (
        customer_state GLOB '[A-Z][A-Z]'
    ),

    CHECK (
        length(customer_city) > 0
    ),

    CHECK (
        order_created_count >= 0
    ),

    CHECK (
        order_item_count >= 0
    ),

    CHECK (
        gmv_cents >= 0
    ),

    CHECK (
        freight_cents >= 0
    )

) STRICT;


CREATE INDEX IF NOT EXISTS
    idx_region_metrics_region_time

ON region_metrics_1m (
    customer_state,
    customer_city,
    window_start
);


-- ============================================================
-- 13. CONSUMER CHECKPOINTS
--
-- next_offset is the next Kafka offset to consume.
--
-- A checkpoint must only advance after the message
-- has been durably handled.
-- ============================================================

CREATE TABLE IF NOT EXISTS consumer_checkpoints (

    consumer_group TEXT NOT NULL,

    kafka_topic TEXT NOT NULL,

    kafka_partition INTEGER NOT NULL,

    next_offset INTEGER NOT NULL,

    last_event_id TEXT,

    max_event_time TEXT,

    updated_at TEXT NOT NULL DEFAULT (
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ),

    PRIMARY KEY (
        consumer_group,
        kafka_topic,
        kafka_partition
    ),

    FOREIGN KEY (last_event_id)
        REFERENCES processed_events(event_id)
        ON DELETE RESTRICT,

    CHECK (
        kafka_topic IN (
            'order-events',
            'payment-events',
            'delivery-events'
        )
    ),

    CHECK (
        kafka_partition >= 0
    ),

    CHECK (
        next_offset >= 0
    ),

    CHECK (
        length(consumer_group) > 0
    )

) STRICT;


-- ============================================================
-- 14. VIEW - ONE MINUTE METRICS
--
-- Ratios are calculated at query time.
--
-- No payment success rate is inferred from payment records.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_metrics_1m AS

SELECT

    window_start,

    strftime(
        '%Y-%m-%dT%H:%M:%SZ',
        window_start,
        'unixepoch'
    ) AS window_start_utc,

    order_created_count,

    order_approved_count,

    order_item_count,

    payment_record_count,

    delivery_dispatched_count,

    delivery_completed_count,

    delivery_with_estimate_count,

    late_delivery_count,

    gmv_cents,

    freight_cents,

    gmv_cents + freight_cents
        AS order_value_cents,

    payment_total_cents,

    CASE
        WHEN order_created_count > 0
        THEN
            1.0 * gmv_cents
            / order_created_count
        ELSE NULL
    END AS aov_cents,

    CASE
        WHEN delivery_with_estimate_count > 0
        THEN
            1.0 * late_delivery_count
            / delivery_with_estimate_count
        ELSE NULL
    END AS late_delivery_rate,

    updated_at

FROM metrics_1m;


-- ============================================================
-- 15. VIEW - FIVE MINUTE METRICS
--
-- Derived from one-minute aggregates.
--
-- Fixed tumbling windows, not rolling windows.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_metrics_5m AS

WITH aggregated AS (

    SELECT

        window_start
            - (window_start % 300)
            AS window_start,

        SUM(order_created_count)
            AS order_created_count,

        SUM(order_approved_count)
            AS order_approved_count,

        SUM(order_item_count)
            AS order_item_count,

        SUM(payment_record_count)
            AS payment_record_count,

        SUM(delivery_dispatched_count)
            AS delivery_dispatched_count,

        SUM(delivery_completed_count)
            AS delivery_completed_count,

        SUM(delivery_with_estimate_count)
            AS delivery_with_estimate_count,

        SUM(late_delivery_count)
            AS late_delivery_count,

        SUM(gmv_cents)
            AS gmv_cents,

        SUM(freight_cents)
            AS freight_cents,

        SUM(payment_total_cents)
            AS payment_total_cents,

        MAX(updated_at)
            AS updated_at

    FROM metrics_1m

    GROUP BY
        window_start - (window_start % 300)

)

SELECT

    window_start,

    strftime(
        '%Y-%m-%dT%H:%M:%SZ',
        window_start,
        'unixepoch'
    ) AS window_start_utc,

    order_created_count,

    order_approved_count,

    order_item_count,

    payment_record_count,

    delivery_dispatched_count,

    delivery_completed_count,

    delivery_with_estimate_count,

    late_delivery_count,

    gmv_cents,

    freight_cents,

    gmv_cents + freight_cents
        AS order_value_cents,

    payment_total_cents,

    CASE
        WHEN order_created_count > 0
        THEN
            1.0 * gmv_cents
            / order_created_count
        ELSE NULL
    END AS aov_cents,

    CASE
        WHEN delivery_with_estimate_count > 0
        THEN
            1.0 * late_delivery_count
            / delivery_with_estimate_count
        ELSE NULL
    END AS late_delivery_rate,

    updated_at

FROM aggregated;


-- ============================================================
-- 16. VIEW - ORDER FINANCIALS
--
-- Items and payments are aggregated separately before joining.
--
-- Prevents many-to-many multiplication of monetary values.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_order_financials AS

WITH item_totals AS (

    SELECT

        order_id,

        COUNT(*) AS order_item_count,

        SUM(price_cents) AS gmv_cents,

        SUM(freight_cents) AS freight_cents

    FROM order_items

    GROUP BY order_id

),

payment_totals AS (

    SELECT

        order_id,

        COUNT(*) AS payment_record_count,

        SUM(payment_value_cents)
            AS payment_total_cents

    FROM payments

    GROUP BY order_id

)

SELECT

    o.order_id,

    o.customer_id,

    o.order_created_at,

    o.customer_state,

    o.customer_city,

    o.has_order_created,

    o.has_order_approved,

    COALESCE(i.order_item_count, 0)
        AS order_item_count,

    COALESCE(i.gmv_cents, 0)
        AS gmv_cents,

    COALESCE(i.freight_cents, 0)
        AS freight_cents,

    COALESCE(i.gmv_cents, 0)
        + COALESCE(i.freight_cents, 0)
        AS order_value_cents,

    COALESCE(p.payment_record_count, 0)
        AS payment_record_count,

    COALESCE(p.payment_total_cents, 0)
        AS payment_total_cents,

    CASE
        WHEN COALESCE(
            p.payment_record_count, 0
        ) > 0
        THEN 1
        ELSE 0
    END AS has_payment_record

FROM orders AS o

LEFT JOIN item_totals AS i
    ON o.order_id = i.order_id

LEFT JOIN payment_totals AS p
    ON o.order_id = p.order_id;


-- ============================================================
-- 17. VIEW - ORDER LIFECYCLE
--
-- Observed state only.
--
-- No fabricated cancelled, failed or refunded states.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_order_lifecycle AS

SELECT

    o.order_id,

    o.customer_id,

    o.customer_unique_id,

    o.customer_state,

    o.customer_city,

    o.order_created_at,

    o.order_approved_at,

    d.dispatched_at,

    d.completed_at,

    COALESCE(
        d.estimated_delivery_at,
        o.estimated_delivery_at
    ) AS estimated_delivery_at,

    o.has_order_created,

    o.has_order_approved,

    CASE

        WHEN d.completed_at IS NOT NULL
            THEN 'delivery_completed'

        WHEN d.dispatched_at IS NOT NULL
            THEN 'delivery_dispatched'

        WHEN o.has_order_approved = 1
            THEN 'order_approved'

        WHEN o.has_order_created = 1
            THEN 'order_created'

        ELSE 'partial_observation'

    END AS observed_lifecycle_state,

    CASE
        WHEN o.has_order_created = 0
        THEN 1
        ELSE 0
    END AS is_partial_order

FROM orders AS o

LEFT JOIN deliveries AS d
    ON o.order_id = d.order_id;


-- ============================================================
-- 18. VIEW - DELIVERY PERFORMANCE
--
-- Negative durations are exposed as anomalies,
-- not silently converted into valid durations.
-- ============================================================

CREATE VIEW IF NOT EXISTS v_delivery_performance AS

WITH delivery_data AS (

    SELECT

        o.order_id,

        o.customer_state,

        o.customer_city,

        o.order_created_at,

        d.dispatched_at,

        d.completed_at,

        COALESCE(
            d.estimated_delivery_at,
            o.estimated_delivery_at
        ) AS estimated_delivery_at

    FROM orders AS o

    INNER JOIN deliveries AS d
        ON o.order_id = d.order_id

    WHERE d.completed_at IS NOT NULL

)

SELECT

    order_id,

    customer_state,

    customer_city,

    order_created_at,

    dispatched_at,

    completed_at,

    estimated_delivery_at,

    CASE

        WHEN order_created_at IS NOT NULL
            AND julianday(completed_at)
                >= julianday(order_created_at)

        THEN
            (
                julianday(completed_at)
                - julianday(order_created_at)
            ) * 86400.0

        ELSE NULL

    END AS delivery_duration_seconds,

    CASE

        WHEN dispatched_at IS NOT NULL
            AND julianday(completed_at)
                >= julianday(dispatched_at)

        THEN
            (
                julianday(completed_at)
                - julianday(dispatched_at)
            ) * 86400.0

        ELSE NULL

    END AS shipping_duration_seconds,

    CASE

        WHEN estimated_delivery_at IS NULL
            THEN NULL

        WHEN julianday(completed_at)
            > julianday(estimated_delivery_at)
            THEN 1

        ELSE 0

    END AS is_late_delivery,

    CASE

        WHEN order_created_at IS NOT NULL
            AND julianday(completed_at)
                < julianday(order_created_at)
            THEN 1

        WHEN dispatched_at IS NOT NULL
            AND julianday(completed_at)
                < julianday(dispatched_at)
            THEN 1

        ELSE 0

    END AS has_timestamp_anomaly

FROM delivery_data;


-- ============================================================
-- 19. VIEW - CATEGORY REVENUE
-- ============================================================

CREATE VIEW IF NOT EXISTS v_category_revenue AS

SELECT

    window_start,

    strftime(
        '%Y-%m-%dT%H:%M:%SZ',
        window_start,
        'unixepoch'
    ) AS window_start_utc,

    category_key,

    order_item_count,

    gmv_cents,

    freight_cents,

    gmv_cents + freight_cents
        AS order_value_cents,

    updated_at

FROM category_metrics_1m;


-- ============================================================
-- 20. VIEW - REGION REVENUE
-- ============================================================

CREATE VIEW IF NOT EXISTS v_region_revenue AS

SELECT

    window_start,

    strftime(
        '%Y-%m-%dT%H:%M:%SZ',
        window_start,
        'unixepoch'
    ) AS window_start_utc,

    customer_state,

    customer_city,

    order_created_count,

    order_item_count,

    gmv_cents,

    freight_cents,

    gmv_cents + freight_cents
        AS order_value_cents,

    updated_at

FROM region_metrics_1m;


-- ============================================================
-- 21. SCHEMA VERSION
-- ============================================================

CREATE TABLE IF NOT EXISTS event_exceptions (
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL CHECK(kafka_partition >= 0),
    kafka_offset INTEGER NOT NULL CHECK(kafka_offset >= 0),
    policy_code TEXT NOT NULL,
    disposition TEXT NOT NULL CHECK(disposition IN ('normalized','excluded','quarantined','observed')),
    event_id TEXT,
    reason TEXT NOT NULL,
    raw_message BLOB NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    PRIMARY KEY(kafka_topic,kafka_partition,kafka_offset,policy_code)
) STRICT;
CREATE INDEX IF NOT EXISTS idx_event_exceptions_disposition ON event_exceptions(disposition,policy_code);
CREATE TABLE IF NOT EXISTS customer_identity_map (
    canonical_id TEXT PRIMARY KEY,
    raw_id TEXT NOT NULL UNIQUE
) STRICT;
UPDATE schema_metadata SET metadata_value='1.1.0', updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')
WHERE metadata_key='schema_version' AND metadata_value='1.0.0';
PRAGMA user_version = 10100;


-- ============================================================
-- 22. COMMIT SCHEMA TRANSACTION
-- ============================================================

COMMIT;


-- ============================================================
-- END OF SQLITE SCHEMA V1.0.0
-- ============================================================