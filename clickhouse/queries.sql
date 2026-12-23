-- Olist Historical Analytics SQL V1.0.0
-- ClickHouse 24.8 | UTC event time | BRL | read-only
-- All history currently loaded, not the full source dataset necessarily.
-- Ratios are fractions; NULL means denominator unavailable.
USE olist_analytics;

-- HA-01 Executive overview: GMV excludes freight; payments are separate.
SELECT sum(order_created_count) AS orders_created,
       sum(order_approved_count) AS orders_approved,
       sum(order_item_count) AS items,
       sum(gmv) AS gmv_brl, sum(freight_value) AS freight_brl,
       sum(order_value) AS order_value_brl, sum(payment_total) AS payments_brl,
       toFloat64(sum(gmv))/nullIf(sum(order_created_count),0) AS aov_brl,
       sum(delivery_completed_count) AS delivered,
       sum(delivery_with_estimate_count) AS delivered_with_estimate,
       sum(late_delivery_count) AS late_deliveries,
       toFloat64(sum(late_delivery_count))/nullIf(sum(delivery_with_estimate_count),0) AS late_delivery_rate
FROM v_metrics_1m;

-- HA-02 Time series: latest 100 windows for interactive inspection.
SELECT * FROM v_metrics_1m ORDER BY window_start DESC LIMIT 100;
SELECT * FROM v_metrics_5m ORDER BY bucket_start DESC LIMIT 100;
SELECT * FROM v_metrics_daily ORDER BY metric_date DESC LIMIT 100;
SELECT * FROM v_metrics_weekly ORDER BY week_start DESC LIMIT 100;

-- HA-03 Observed lifecycle, not final source order status.
SELECT observed_lifecycle_state, count() AS orders,
       countIf(is_partial_order = 1) AS partial_orders
FROM v_order_lifecycle GROUP BY observed_lifecycle_state ORDER BY orders DESC;
SELECT * FROM v_order_lifecycle ORDER BY order_created_at DESC, order_id LIMIT 100;
SELECT * FROM v_order_financials ORDER BY order_created_at DESC, order_id LIMIT 100;

-- HA-04 Payment method. Payment time is an approval-time proxy.
SELECT payment_type, count() AS payment_records, uniqExact(order_id) AS orders,
       sum(toDecimal128(payment_value,2)) AS payment_total_brl,
       countIf(timestamp_is_proxy = 1) AS proxy_records
FROM v_payments GROUP BY payment_type ORDER BY payment_total_brl DESC;
SELECT payment_installments, count() AS payment_records,
       sum(toDecimal128(payment_value,2)) AS payment_total_brl
FROM v_payments GROUP BY payment_installments ORDER BY payment_installments;

-- HA-05 Delivery: completed orders only; no estimate is not on-time.
SELECT count() AS completed_orders,
       countIf(isNotNull(estimated_delivery_at)) AS with_estimate,
       countIf(is_late_delivery = 1) AS late_orders,
       countIf(isNull(estimated_delivery_at)) AS without_estimate,
       countIf(has_timestamp_anomaly = 1) AS timestamp_anomalies,
       avgOrNull(delivery_duration_seconds)/86400 AS avg_delivery_days,
       avgOrNull(shipping_duration_seconds)/86400 AS avg_shipping_days,
       toFloat64(countIf(is_late_delivery = 1))/nullIf(countIf(isNotNull(estimated_delivery_at)),0) AS late_delivery_rate
FROM v_delivery_performance;
SELECT * FROM v_delivery_performance ORDER BY completed_at DESC, order_id LIMIT 100;

-- HA-06 Product category GMV (not profit or settled revenue).
SELECT category_key, sum(order_item_count) AS items, sum(gmv) AS gmv_brl,
       sum(freight_value) AS freight_brl, sum(order_value) AS order_value_brl
FROM v_category_revenue GROUP BY category_key ORDER BY gmv_brl DESC, category_key LIMIT 100;

-- HA-07 Customer geography; unknown geography excluded by source view.
SELECT customer_state, sum(order_created_count) AS orders,
       sum(gmv) AS gmv_brl, sum(order_value) AS order_value_brl
FROM v_region_revenue GROUP BY customer_state ORDER BY gmv_brl DESC;
SELECT customer_state, customer_city, sum(order_created_count) AS orders,
       sum(gmv) AS gmv_brl
FROM v_region_revenue GROUP BY customer_state, customer_city ORDER BY gmv_brl DESC LIMIT 100;

-- HA-08 Seller performance by day; multi-seller orders count per seller.
SELECT * FROM v_seller_delivery_performance ORDER BY delivery_date DESC, seller_id LIMIT 100;
SELECT seller_id, sum(delivered_order_count) AS delivered_orders,
       sum(delivery_with_estimate_count) AS with_estimate,
       sum(late_delivery_count) AS late_orders,
       toFloat64(sum(late_delivery_count))/nullIf(sum(delivery_with_estimate_count),0) AS late_delivery_rate
FROM v_seller_delivery_performance GROUP BY seller_id ORDER BY delivered_orders DESC, seller_id LIMIT 100;

-- HA-09 Data quality: distinguish logical event identity from transport identity.
SELECT count() AS event_identities,
       sum(physical_row_count) AS physical_rows,
       countIf(content_variant_count = 1) AS canonical_identities,
       countIf(content_variant_count > 1) AS conflicting_identities,
       sumIf(physical_row_count - 1, content_variant_count = 1) AS nonconflicting_duplicate_rows
FROM v_event_identity_summary;
SELECT kafka_topic, kafka_partition, count() AS physical_rows,
       uniqExact(kafka_offset) AS unique_offsets,
       count()-uniqExact(kafka_offset) AS repeated_offsets,
       min(kafka_offset) AS first_offset, max(kafka_offset) AS last_offset
FROM raw_events GROUP BY kafka_topic, kafka_partition ORDER BY kafka_topic, kafka_partition;
SELECT * FROM v_conflicting_events ORDER BY event_id LIMIT 100;
SELECT event_type, count() AS canonical_events, min(event_time) AS first_event_time,
       max(event_time) AS last_event_time FROM v_canonical_events GROUP BY event_type ORDER BY event_type;

-- HA-10 Batch monitoring.
SELECT batch_id, status, started_at, source_object_count, raw_event_count,
       canonical_event_count, duplicate_event_count, conflicting_event_count,
       rejected_event_count, order_count, order_item_count, payment_count, delivery_count
FROM v_batch_runs ORDER BY started_at DESC LIMIT 20;

-- HA-11 Reconciliation baseline: full minute-level additive metrics.
-- For actual comparison, restrict both layers to the same replay scope and
-- half-open UTC event-time interval. Convert BRL decimals to integer cents.
-- Do not average AOV or late rates across windows.
SELECT window_start_epoch, order_created_count, order_approved_count,
       order_item_count, payment_record_count, delivery_dispatched_count,
       delivery_completed_count, delivery_with_estimate_count, late_delivery_count,
       toInt128(gmv * 100) AS gmv_cents,
       toInt128(freight_value * 100) AS freight_cents,
       toInt128(order_value * 100) AS order_value_cents,
       toInt128(payment_total * 100) AS payment_total_cents
FROM v_metrics_1m ORDER BY window_start_epoch;
