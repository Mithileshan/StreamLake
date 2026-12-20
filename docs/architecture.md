# StreamLake architecture

## Components

| Component | Role |
| --- | --- |
| `src/producers/generator.py` | Seeded synthetic event generator and Kafka publisher. Generates normal events plus controlled malformed JSON, missing required fields, unsupported schema versions, duplicates, out-of-order and late events. Also defines the fixed 34-message acceptance workload. |
| `src/streaming/jobs.py` | Spark Structured Streaming jobs: `start_bronze`/`run_bronze`, `run_silver`, `run_gold_sales`, `run_gold_product`, `run_gold_conversion`, `run_gold`, `run_pipeline`. |
| `src/schemas/events.py` | Explicit Spark JSON schema used by permissive `from_json`. |
| `src/schemas/constants.py` | Event types, schema versions, order/product/session/amount event groups. |
| `src/analytics/export.py` | Exports Gold tables, layer counts, quarantine reasons and sample records to JSON for verification and dashboard. |
| `src/config.py` | Environment-driven configuration (Kafka, S3 endpoint/credentials/bucket, checkpoints, watermark/window, Spark master/shuffle partitions). |
| `dashboard/streamlit_app.py` | Streamlit dashboard reading exported JSON. |

## Bronze layer

`start_bronze` reads Kafka (`subscribe=<topic>`, `startingOffsets=earliest`, `failOnDataLoss=false`) and preserves
`topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `key`, `raw_value` (raw JSON string),
`ingestion_time` and `ingestion_date`. Writes are append-mode Delta partitioned by `ingestion_date` with a
checkpoint at `CHECKPOINT_ROOT/<namespace>/bronze`. Bronze is the replay source.

## Silver layer

`run_silver` streams Bronze Delta with `maxFilesPerTrigger=50` and `foreachBatch`, checkpointed at
`CHECKPOINT_ROOT/<namespace>/silver`.

Parsing is permissive. A record is quarantined with the first matching reason in this order:

1. `malformed_json` — parsed struct is null or all of event_id/event_type/event_time/customer_id are null.
2. `missing_event_id`, `invalid_event_id` (must match `^[A-Za-z0-9_-]{4,80}$`).
3. `unknown_event_type` — not one of the supported event types.
4. `invalid_event_time` — unparseable timestamp.
5. `unsupported_schema_version` — not in supported versions (1, 2).
6. `missing_customer_id`.
7. `missing_channel_v2` — schema version 2 requires `payload.channel`.
8. `missing_order_id` for order events, `missing_product_id` for product events, `missing_session_id` for
   session events.
9. `invalid_amount` for amount events (`payload.amount_cents` missing or negative).
10. `invalid_quantity` for `cart_add` (`payload.quantity` missing or < 1).

Invalid records are written to the quarantine Delta table with topic/partition/offset, raw value,
ingestion_time, reason, declared event_time/schema_version and rejected_at; MERGE keyed on Kafka coordinates.

Valid records are deduplicated by `event_id`: rows are ordered by `(topic, kafka_partition, kafka_offset)` and
the first row per `event_id` is kept (`row_number() == 1`). Existing Silver `event_id`s are excluded with a
left anti-join, and new rows are inserted with Delta MERGE (`t.event_id = s.event_id`, insert when not
matched) into Silver partitioned by `event_date`.

### Late-event and watermark semantics

For each batch, `max_event_time` is the maximum of the existing Silver maximum and the batch maximum.
A valid event is flagged `late = true` when `event_time < max_event_time - watermark_seconds`. The flag is
stored in Silver. Late events remain queryable and are counted in `event_stats`; Gold business aggregates
exclude them so closed event-time windows are not rewritten. This is a deterministic batch-level late flag
(84 s / 120 s watermark in acceptance) rather than Spark's stateful watermark operator, because the Gold
layer uses `foreachBatch` MERGEs.

`event_stats` records per (run_id, layer, batch_id): ingested, valid, duplicates, quarantined, late, new_valid.

## Gold layer

Gold uses Structured Streaming `foreachBatch` over Silver Delta with a per-job checkpoint. For each batch the
handler finds the event-time windows affected by qualifying non-late events in the batch, reads the full Silver
table for those windows, recomputes aggregates, and MERGEs them by window key. This makes reruns and replays
idempotent at the aggregate-key level: recomputed windows overwrite the same Delta rows.

| Table | Key | Metrics |
| --- | --- | --- |
| `sales_windows` | `window_start` | orders, gross_revenue_cents, refund_cents, net_revenue_cents, shipments |
| `product_activity` | `window_start`, `product_id` | views, carts, units |
| `customer_conversion` | `window_start` | sessions, ordering_sessions, orders, conversion_rate |
| `event_stats` | `run_id`, `layer`, `batch_id` | ingested, valid, duplicates, quarantined, late, new_valid |

Event-time windows are fixed, non-overlapping tumbling windows: `window_start = floor(epoch(event_time) /
window_seconds) * window_seconds`, `window_end = window_start + window_seconds`.

## Idempotency and delivery semantics

- Bronze: Structured Streaming Kafka source + checkpoint + append-only Delta; each Kafka offset is committed
  once per checkpoint. Replaying the topic with the same checkpoint reads only new offsets.
- Silver/quarantine: Delta MERGE with business keys (`event_id`, Kafka coordinates).
- Gold: Delta MERGE recomputation per affected aggregate key.
- Exactly-once processing is **not** claimed; the guarantee is idempotent business records under retries,
  restarts and republished duplicates, verified by acceptance replay checks.
