# Dataset Contract V1.0.0

**Status:** FROZEN | **Approved:** 2026-12-21 | **Readiness:** READY_WITH_EXCEPTIONS

## Scope

Full replay of this fingerprinted dataset; unique business events; both stores caught up to same event scope. No Kafka publication or pipeline validation performed.

Raw quality: FAIL; policy validation: PASS. Audit V1.3.0; policy V1.0.0; config V1.1.0; event schema V1.0.0.

Audit run: `012975e631e2b56e2d6a09a1bc89ac04`. All 11 reported policy criteria passed.

## Source identity

| File | Rows | Bytes | SHA-256 |
|---|---:|---:|---|
| olist_orders_dataset.csv | 99441 | 17654914 | `8df58ef3d2d7e9944010f7beecd9b75367f5588ec6e3c91cec19ae3345ef9ecf` |
| olist_order_items_dataset.csv | 112650 | 15438671 | `0bc4d068c4fe38cbb01bd90e8746e3c613fe7b4baef75fab7b0e329701c3e279` |
| olist_order_payments_dataset.csv | 103886 | 5777138 | `4f713964f2815dbbaa40b9488268c55aac3627bfce5aa96cf58d1f3616de3cc0` |
| olist_customers_dataset.csv | 99441 | 8562358 | `599f71c7d0b5d57d0ef58bf038c7584568c9a25976b54905926f68ef271c19fb` |
| olist_products_dataset.csv | 32951 | 2379446 | `3e6569628a17fbc75fd206ee357b59e20364b9afa90f5b6cd5b4d624c58aa9cc` |
| olist_sellers_dataset.csv | 3095 | 174703 | `1f643d2b950373b85735e7794b20986f528d7a000432e7c6f9bcbb44d0846a0e` |
| product_category_name_translation.csv | 71 | 2613 | `a81f0d1f27b27e7293f761bc79e3ce8f348ee39c4b3ed3e49bde38f478586278` |
| olist_order_reviews_dataset.csv | 99224 | 14451670 | `012b61c7593e34f51fa614efdf802b9c7056ce6aae5307ddb93236e7cfc797d7` |
| olist_geolocation_dataset.csv | 1000163 | 61273883 | `b514f6fc991b9566aeba02aa5d67e2c3630f034b60a0e05aa0d082a3b66d88d6` |

Total bytes: 125,715,396.

## Event contract

Source timezone America/Sao_Paulo; UTC target; ambiguous fold=0. UUIDv5 identity per event_schema.py; Kafka key order_id; three partitions per topic. Payment time uses order_approved_at as proxy. No fabricated lifecycle events.

| Event | Candidates | Strict accepted | Policy accepted |
|---|---:|---:|---:|
| order.created | 99,441 | 99,422 | 99,440 |
| order.approved | 99,281 | 99,272 | 99,281 |
| delivery.dispatched | 97,658 | 97,658 | 97,658 |
| delivery.completed | 96,476 | 96,476 | 96,476 |
| payment.recorded | 103,711 | 103,702 | 103,711 |
| Total | 496,567 | 496,530 | 496,566 |

36 recovered; 1 quarantined; zero duplicate IDs, lost, changed or unexpected rejected events.

| Topic | Unique events |
|---|---:|
| order-events | 198,721 |
| payment-events | 103,711 |
| delivery-events | 194,134 |

## Financial baseline

All BRL values are exact decimal strings in JSON; SQLite uses integer centavos. GMV excludes freight; order value = GMV + freight; recorded payments are separate.

| Metric | Raw BRL | Strict BRL | Policy BRL | Excluded BRL | SQLite centavos |
|---|---:|---:|---:|---:|---:|
| gmv | 13591643.70 | 13589687.48 | 13591494.70 | 149.00 | 1359149470 |
| freight | 2251909.54 | 2251476.53 | 2251859.97 | 49.57 | 225185997 |
| payment | 16008872.12 | 15970270.10 | 15971742.35 | 37129.77 | 1597174235 |
| order_value | 15843553.24 | 15841164.01 | 15843354.67 | 198.57 | 1584335467 |

## Approved exception policy

- **DEP-01:** Normalize only quoted 32-character lowercase hexadecimal customer_unique_id; block collisions and trace original.
- **DEP-02:** Resolve ambiguous local timestamps with fold=0; record assumption and UTC conversion.
- **DEP-03:** Quarantine nonexistent timestamps.
- **DEP-04:** Quarantine invalid timestamp formats.
- **DEP-05:** Quarantine affected event for missing customer reference; retain other valid events.
- **DEP-06:** Do not emit payment.recorded without approval timestamp.
- **DEP-07:** Do not emit lifecycle event without corresponding timestamp.
- **DEP-08:** Preserve source chronological anomalies; support out-of-order processing.
- **DEP-09:** Preserve source monetary values and financial discrepancies.
- **DEP-10:** Allow null product category.
- **DEP-11:** Preserve original category name when translation missing.
- **DEP-12:** Deduplicate identical event identities; detect conflicting business content; block unexpected duplicates at generation acceptance.
- **DEP-13:** Never modify raw CSV.
- **DEP-14:** Trace all exception decisions.
- **DEP-15:** Verify SHA-256 fingerprints.

Approved quarantine: order.created for order `21533e635256523fb56f1ce0d97439b9`, missing customer `89bd3cf6475e5036e8e417aa3851e548`. Remaining FAIL checks: DA-05 customer reference and DA-11 event rejection. 175 payment records without approval are outside candidate count; excluded payment 37129.77 BRL.

## Replay boundaries

First: 2016-09-05T00:15:19+00:00; last: 2018-10-17T20:30:18+00:00; span: 66773699 seconds. Default 3600x; ideal duration 18548.25 seconds; maximum observed serialized event 4584 bytes. Actual runtime not measured here.

## Acceptance and limitations

Producer must verify source hashes, event schema, unique identities, topic counts, financial totals and approved exclusions before accepting full replay. Speed and batch must reconcile the same event scope; do not sum overlapping stores. Changes to source or policy require revalidation and a new approved contract version.

- Fingerprints taken from audit report, not independently recomputed from CSV.
- Strict baseline taken from embedded strict checks, not independently verified strict report.
- Source timezone and fold=0 are approved assumptions, not verified historical instants.
- Payment timestamp is approval proxy, not proof of payment success.
- Counts and sums do not prove event-level equivalence; generation must validate canonical content.
