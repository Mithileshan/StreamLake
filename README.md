# StreamLake — Real-Time Event Lakehouse

StreamLake is a real-time e-commerce event pipeline that ingests synthetic events from Apache Kafka with Spark
Structured Streaming and writes Bronze, Silver and Gold Delta Lake tables to local S3-compatible object
storage (LocalStack S3). It demonstrates streaming ingestion, schema validation, event-time processing with
watermarks, deduplication, quarantine, idempotent incremental aggregates and checkpoint recovery.

**Status:** Implemented and verified in GitHub-hosted CI (real Kafka 3.9.1, Spark 3.5.5, Delta Lake 3.2.1 and
LocalStack 4.0). All workload data is synthetic. See [docs/verification.md](docs/verification.md).

## Business problem

E-commerce teams need near-real-time order, revenue, product activity and conversion metrics without losing
raw events, double-counting revenue across restarts, or silently dropping malformed events. StreamLake keeps
raw Kafka records replayable in Bronze, produces validated and deduplicated Silver records, and maintains
idempotent Gold aggregates.

## Engineering objectives

- Genuine Kafka → Spark Structured Streaming → Delta Lake pipeline with checkpoints and S3-compatible storage.
- Raw preservation with Kafka topic/partition/offset coordinates for replay and quarantine attribution.
- Schema enforcement and versioning policy, malformed/missing-field quarantine with reasons.
- Event-time window aggregation with an explicit watermark-based late-event flag.
- Idempotent writes keyed by Kafka coordinates (Bronze/quarantine), `event_id` (Silver) and aggregate key (Gold).
- Independent reference verification, deterministic acceptance, benchmark measurements and a query dashboard.

## Implemented features

- Configurable Kafka topic and partition count (`KAFKA_TOPIC`, `KAFKA_PARTITIONS`).
- Seeded synthetic event generator supporting normal plus controlled malformed, duplicate, out-of-order and
  late events (`src/producers/generator.py`).
- Streaming jobs (`src/streaming/jobs.py`):
  - **Bronze:** Kafka read (topic, partition, offset, timestamp, key, raw value, ingestion metadata),
    append to Delta partitioned by `ingestion_date`, checkpointed.
  - **Silver:** permissive JSON parsing, schema-version handling (v1/v2, v2 requires `payload.channel`),
    validation rules with reason codes, quarantine table, deduplication by `event_id` (first Kafka offset wins),
    late flag `event_time < max_event_time - watermark`, MERGE keyed on `event_id`.
  - **Gold:** `foreachBatch` incremental recomputation of affected event-time windows with idempotent MERGE:
    `sales_windows` (orders, gross revenue, refunds, net revenue, shipments), `product_activity`
    (views, carts, units), `customer_conversion` (sessions, ordering sessions, orders, conversion rate), and
    `event_stats` processing statistics per batch.
- Schema validation policy: unknown event types, missing required fields, unsupported schema versions, invalid
  amounts/quantities go to quarantine with explicit reasons; missing optional fields default safely.
- Checkpoint-based restart and replay shown in acceptance (publish the same workload again; Silver rows and Gold
  aggregates stay unchanged while duplicate stats increase).
- Analytics export (`src/analytics/export.py`) and Streamlit dashboard (`dashboard/streamlit_app.py`) reading
  exported Gold tables and layer statistics.
- Operational metrics through `event_stats`, layer counts, quarantine reasons and processing statistics.

## Technology stack

| Component | Version |
| --- | --- |
| Python | 3.11 |
| Apache Kafka | apache/kafka:3.9.1 (KRaft, single broker) |
| Apache Spark / PySpark | 3.5.5 (`local[2]`) |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.1` |
| S3-compatible storage | LocalStack 4.0 S3 (`localstack/localstack:4.0`) via Hadoop S3A 3.3.4 / AWS SDK 1.12.262 |
| Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5` |
| Dashboard | Streamlit (pinned in `requirements.txt`) |
| Testing | pytest 8.x |
| CI | GitHub Actions (Docker Compose on ubuntu-latest), Playwright screenshots |

MinIO is not used: the proposed stack named MinIO, but the MinIO Docker Hub repository is unavailable
(404) and `dl.min.io` returned HTTP 410 at implementation time, so the pipeline uses LocalStack S3 through
the standard S3A API without changing the Delta Lake/S3 storage model.

## Architecture

```text
Synthetic event generator (seeded, Python)
        │  JSON messages
        ▼
Apache Kafka topic (configurable partitions)
        │  Spark Structured Streaming (Kafka source, checkpoint)
        ▼
Bronze Delta table  (raw value, Kafka coordinates, ingestion metadata)  s3a://<bucket>/<ns>/warehouse/bronze
        │  foreachBatch: parse + validate + deduplicate + late flag (checkpoint)
        ├──────────────► Quarantine Delta table (reason, raw payload, Kafka coordinates)
        ▼
Silver Delta table  (typed events, late flag, event_date partition, MERGE by event_id)
        │  Structured Streaming foreachBatch, affected-window recomputation (checkpoints)
        ▼
Gold Delta tables: sales_windows · product_activity · customer_conversion · event_stats
        │  export to JSON evidence
        ▼
Streamlit dashboard / SQL queries
```

See [docs/architecture.md](docs/architecture.md) for layer contracts and data flow details.

## Data flow

1. `src/producers/generator.py` creates seeded synthetic events with `event_id`, `event_type`, `event_time`,
   `emitted_at`, `schema_version`, `customer_id`, optional `order_id`/`product_id`/`session_id`, and `payload`.
2. Producer publishes JSON messages to Kafka.
3. `run_bronze` streams Kafka into Bronze Delta.
4. `run_silver` reads Bronze Delta via Structured Streaming and writes Silver, quarantine and `event_stats`.
5. `run_gold` recomputes Gold aggregates for windows touched by new Silver rows and MERGEs them idempotently.
6. `export_all` writes Gold tables and layer summary JSON for verification and the dashboard.

## Repository structure

```text
src/
  producers/generator.py      seeded synthetic event generator + Kafka publish
  streaming/jobs.py           Spark + Delta Bronze/Silver/Gold jobs
  schemas/constants.py        event types, schema versions, event categories
  schemas/events.py           explicit JSON schema for `from_json`
  analytics/export.py         Gold/layer export to JSON evidence
  quality/validate.py         standalone record validation helpers
  config.py                   environment-driven configuration
configs/ (environment variables documented in .env.example)
tests/
  unit/                       generator/config/schema unit tests
  acceptance/                 deterministic end-to-end acceptance + independent reference calculator
benchmarks/run.py             10k+ event pipeline benchmark
dashboard/streamlit_app.py    Streamlit analytical dashboard
scripts/screenshot.py         Playwright screenshot capture (CI)
docs/                         architecture, operations, verification, benchmarks, security
docker-compose.yml            Kafka, LocalStack, Spark image, dashboard
Dockerfile                    Python 3.11 + OpenJDK 17 image with pre-warmed Spark/Delta/S3A/Kafka jars
```

## Setup instructions

Requirements: Docker with Compose (CI uses GitHub-hosted ubuntu-latest; local Docker is not available on the
Windows development machine used for this project). Copy `.env.example` values if you want to override defaults.

```bash
docker compose build spark
docker compose up -d --wait kafka localstack
```

## Pipeline execution instructions

Run the full deterministic pipeline inside the Spark container:

```bash
# deterministic seeded pipeline on the default topic with configured namespace
docker compose run --rm spark python -m tests.acceptance.acceptance
```

Run the benchmark (choose workload size 10,000 / 50,000 / 100,000):

```bash
docker compose run --rm spark python -m benchmarks.run --events 10000 --seed 42
docker compose run --rm spark python -m benchmarks.run --events 50000 --seed 43
```

Start the dashboard (reads `evidence/exports/<namespace>/`):

```bash
docker compose up -d --wait dashboard   # http://127.0.0.1:18501
```

The CI workflow runs unit tests, acceptance and the 10,000-event benchmark, then captures the dashboard
screenshot as an artifact.

## Database or storage design

Storage is an S3-compatible bucket (`S3_BUCKET`, default `streamlake`) accessed via S3A, with Delta Lake tables:

| Layer | Path | Partitioning | Key / idempotency |
| --- | --- | --- | --- |
| Bronze | `s3a://<bucket>/<namespace>/warehouse/bronze` | `ingestion_date` | append only via checkpoint; Kafka coordinates identify each record |
| Quarantine | `s3a://<bucket>/<namespace>/warehouse/quarantine/events` | none | MERGE on `(topic, kafka_partition, kafka_offset)` |
| Silver | `s3a://<bucket>/<namespace>/warehouse/silver` | `event_date` | MERGE on `event_id` (first offset wins) |
| Gold sales | `.../warehouse/gold/sales_windows` | none | MERGE on `window_start` |
| Gold product | `.../warehouse/gold/product_activity` | none | MERGE on `(window_start, product_id)` |
| Gold conversion | `.../warehouse/gold/customer_conversion` | none | MERGE on `window_start` |
| Gold stats | `.../warehouse/gold/event_stats` | none | MERGE on `(layer, batch_id)` (stable across checkpoint retries) |

Checkpoints are stored under `CHECKPOINT_ROOT/<namespace>/<job>` and reused across restarts so Kafka offsets
and Delta commits are consistent. Bronze keeps raw payloads; Silver drops nothing valid and quarantines
invalid records instead of silently discarding them.

### Gold metrics definitions

- `orders`: count of non-late `order_created` events in the event-time window.
- `gross_revenue_cents`: sum of `payload.amount_cents` of non-late `payment_captured` events.
- `refund_cents`: sum of `payload.amount_cents` of non-late `refund_issued` events.
- `net_revenue_cents = gross_revenue_cents - refund_cents`.
- `shipments`: count of non-late `shipment_created` events.
- `product_activity`: per product and window, counts of non-late `product_view` and `cart_add`, and sum of
  quantities for `cart_add`.
- `customer_conversion`: distinct `session_id` sessions, distinct sessions with an `order_created`, orders,
  and `conversion_rate = ordering_sessions / sessions` (rounded to 6 decimals).

Late events (outside the watermark) remain in Silver with `late = true` and are excluded from Gold business
totals to avoid rewriting already-closed windows; they are counted in `event_stats`.

## API documentation

StreamLake has no REST API; the query interface is the Gold Delta tables, the exported JSON evidence and the
Streamlit dashboard. See [docs/architecture.md](docs/architecture.md) for table schemas.

## Testing instructions

```bash
docker compose run --rm spark python -m pytest tests/unit -q
docker compose run --rm spark python -m tests.acceptance.acceptance
```

The acceptance test uses a fixed 34-message workload (23 valid unique — 21 non-late and 2 late outside the
watermark — 3 duplicates, 8 invalid: 2 malformed JSON and 6 schema-invalid) with watermark 120 s and window
60 s, and compares all layers against an independent Python reference calculator (`tests/acceptance/reference.py`).
It verifies Bronze offset uniqueness, Silver event IDs, late rows, quarantine reasons, Gold sales/product/
conversion windows, partial Bronze micro-batch restart, Silver post-write failure recovery and replay
idempotency. Latest result: 11/11 checks passed (`docs/acceptance.json`).

## Actual benchmark results

GitHub-hosted Docker Compose runner, commit `a10899c2a296a6e2a86ca3bc4b719455b278cb34`, 4 vCPU / 15,982 MB RAM,
Python 3.11.18, Spark 3.5.5, Delta 3.2.1, OpenJDK 17, Spark master `local[2]`, 4 shuffle partitions, Kafka 3
partitions, seed 42, 1 repetition, watermark/window 300 s (full JSON in `benchmarks/results_10000_events.json`):

| Measurement | Value |
| --- | --- |
| Events produced | 10,000 |
| Producer delivery duration (not pipeline throughput) | 0.340 s (29,399.8 eps producer-only) |
| Bronze ingestion duration | 11.392 s |
| Silver processing duration | 15.664 s |
| Gold processing duration | 16.336 s |
| End-to-end duration | 43.732 s |
| End-to-end throughput (produced → Gold) | 228.7 events/s |
| Events ingested in Bronze | 10,000 |
| Valid unique Silver records | 9,700 |
| Duplicate records | 100 |
| Quarantined records | 200 |
| Late records | 0 |
| Recovery replay (1,000 messages replayed) | 12.901 s; Silver rows remain 9,700; Gold unchanged; duplicates counted 1,080 |
| Gold query median latency (`sales_totals` / `top_products` / `conversion_trend`) | 562.96 ms / 439.20 ms / 607.17 ms |

Correctness against the independent reference calculator passed for Silver, duplicates, quarantine, late counts,
Gold sales, product and conversion. Workload sizes 50,000 and 100,000 are supported by the CLI but were not
executed on this runner. Synthetic workload only; not production-scale evidence.

## Failure recovery procedures

- **Job interruption / restart:** jobs use Delta checkpoints; restart the same command (`run_bronze`, then
  `run_silver`, `run_gold`) and Structured Streaming resumes from the last committed offset/batch. Delta
  transactions and MERGE keys prevent duplicate Silver/Gold business records; Bronze appends only new offsets.
- **Replay:** republish records to Kafka or re-run the pipeline with the same checkpoint/namespace; Silver
  `event_id` anti-join and Gold MERGE keep business aggregates unchanged and increment duplicate stats.
- **Quarantine:** inspect `quarantine/events` (reason, raw value, Kafka coordinates) and
  `evidence/exports/<namespace>/quarantine_sample.json`; correct the producer/schema or publish a corrected
  event with a new record, then rerun.
- **S3/Kafka restart:** container volumes (`localstack-data`, `checkpoints`) and Kafka container data persist
  within the Compose run; in CI everything runs in one job. LocalStack runs with `PERSISTENCE=0` in the demo
  Compose file, so object-store state is not durable across Compose project teardown; checkpoints on the
  `checkpoints` volume plus re-publishing to Kafka is the documented recovery path.
- **Late events:** kept in Silver with `late = true` and reported in `event_stats`; they are not folded into
  already-emitted Gold windows.

See [docs/operations.md](docs/operations.md).

## Security considerations

- Demonstration trust boundary: local Docker Compose services bound to `127.0.0.1` with LocalStack test
  credentials (`test`/`test`), single-broker Kafka without authentication, and synthetic data only. This is
  not a hardened production configuration.
- No real credentials or cloud accounts are used; `.env.example` contains local-only values.
- SQL/table identifiers are code-defined; no user input is interpolated into queries.
- Spark UI is disabled (`spark.ui.enabled=false`).
- Dependency and container-image scanning is not yet configured for StreamLake; this is a documented
  limitation. See [docs/security.md](docs/security.md).

## Known limitations

- Exactly-once processing is **not** claimed. Idempotency is achieved with Delta checkpoints and MERGE keys at
  the business-record level; `foreachBatch` is not a native transactional sink.
- Synthetic events only; single-node Spark `local[2]`, single Kafka broker, ephemeral LocalStack S3.
- Only the 10,000-event workload was measured; 50k/100k are supported but unexecuted.
- Acceptance now stops Bronze after a partial micro-batch (3 of 34 records) and injects a Silver mid-batch
  failure after business/stats writes but before checkpoint commit, then restarts from the same checkpoint and
  verifies no duplicate Silver or stats rows. This is controlled failure injection, not an OS-level kill during
  an active JVM write; see `docs/acceptance.json`.
- No schema-evolution registry beyond explicit supported `schema_version` values (1 and 2); v2 requires
  `payload.channel` and defaults it to `web` for v1.
- Watermark is implemented as an explicit batch-level event-time comparison (`max_event_time - watermark`)
  rather than Spark's stateful streaming watermark operator, because Gold uses `foreachBatch` MERGEs.
- Dashboard is demonstration UI over exported JSON; it is not a real-time serving layer.

## Demonstration screenshots

![StreamLake dashboard](docs/screenshots/streamlake_dashboard.png)

Captured from the running StreamLake Streamlit dashboard during CI (`scripts/screenshot.py`).

## Documentation

- [docs/architecture.md](docs/architecture.md) — layers, schemas, watermark/dedup semantics.
- [docs/operations.md](docs/operations.md) — run, recovery, replay, quarantine procedures.
- [docs/verification.md](docs/verification.md) — CI verification and acceptance evidence.
- [docs/benchmarks.md](docs/benchmarks.md) — benchmark method, environment, results, limitations.
- [docs/security.md](docs/security.md) — trust boundary, credentials, scanning status.

GitHub: https://github.com/Mithileshan/StreamLake
