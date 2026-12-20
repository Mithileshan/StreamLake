# StreamLake verification

## Verification environment

GitHub Actions `ubuntu-latest` runner with Docker Compose: `apache/kafka:3.9.1`, `localstack/localstack:4.0`,
and the StreamLake Spark image (Python 3.11.18, PySpark 3.5.5, Delta Spark 3.2.1, OpenJDK 17, Hadoop S3A 3.3.4,
AWS SDK bundle 1.12.262, Spark Kafka connector 3.5.5). Local Docker is unavailable on the Windows development
machine, so all infrastructure-dependent verification runs in GitHub-hosted CI.

## CI workflow (`.github/workflows/ci.yml`)

1. Build Spark image.
2. Start Kafka and LocalStack with health checks (`--wait`).
3. `python -m pytest tests/unit -q` — 5 unit tests.
4. `python -m tests.acceptance.acceptance` — 11 acceptance checks against real Kafka, Spark, Delta and S3.
5. `python -m benchmarks.run --events 10000 --seed 42` — benchmark with independent correctness checks.
6. Start dashboard from exported evidence, capture Playwright screenshot.
7. Upload `streamlake-evidence` artifact (`acceptance.json`, `benchmark.json`, screenshot) and logs on failure.

Workflow timeout: 45 minutes.

## Deterministic acceptance workload

`tests/acceptance/acceptance.py` publishes a fixed 34-message synthetic workload (seed 11) to a fresh Kafka
topic with 3 partitions, then runs Bronze (stopped after the first 3-record micro-batch and restarted from the
same checkpoint), Silver (with an injected failure after business/stats writes but before checkpoint commit,
then restarted) and Gold, and compares every layer with the independent Python reference calculator in
`tests/acceptance/reference.py`.

Workload design: 34 total; 23 valid unique (21 non-late, 2 late outside the 120 s watermark);
3 duplicates; 8 invalid (2 malformed JSON + 6 schema-invalid); 2 out-of-order within the watermark.
Watermark 120 s, window 60 s.

| Check | Latest result |
| --- | --- |
| `bronze_ingests_all_produced_once` | passed (34 rows, 34 distinct offsets) |
| `silver_event_ids_match_independent_reference` | passed (23 event IDs) |
| `silver_late_rows` | passed (2 late rows) |
| `quarantine_reasons_match_reference` | passed (8 rows; reasons: malformed_json 2, missing_event_id 1, unknown_event_type 1, unsupported_schema_version 1, missing_channel_v2 1, missing_order_id 1, invalid_amount 1) |
| `silver_mid_batch_failure_recovered_without_duplicate_stats` | passed |
| `silver_stats_counts` | passed |
| `gold_sales_windows_match_reference` | passed (3 windows) |
| `gold_product_activity_matches_reference` | passed |
| `gold_customer_conversion_matches_reference` | passed |
| `replay_does_not_duplicate_business_records` | passed (Silver remains 23; Bronze 68 = 2×34; Gold unchanged) |
| `replay_increments_duplicate_stats` | passed |

Recovery evidence from the latest acceptance run (`docs/acceptance.json`): Bronze was stopped after a partial
3-record micro-batch, restarted with the same checkpoint and ended with 34 rows / 34 distinct offsets.
Silver was failed after writing rows and `event_stats` but before the checkpoint commit; the restart reused
the checkpoint and produced no duplicate Silver rows and no duplicate `(layer, batch_id)` stats key. This is
controlled mid-batch failure injection; an OS-level SIGKILL during an active JVM write is not claimed.

## Unit tests

`tests/unit/test_streamlake.py` covers configuration defaults/namespace paths, event schema/constants,
generator determinism and acceptance workload properties, and validation helpers.

## Evidence artifacts

- `docs/acceptance.json` — full acceptance evidence from CI run at commit `a10899c2a296a6e2a86ca3bc4b719455b278cb34`.
- `benchmarks/results_10000_events.json` — benchmark evidence from the same CI run.
- `docs/screenshots/streamlake_dashboard.png` — dashboard screenshot from CI.

## Known verification limits

- Local Docker/Windows execution was not available; all infrastructure checks ran on GitHub-hosted runners.
- Mid-batch recovery uses controlled `stop()` and an injected post-write exception; it does not issue an
  OS-level process kill during an active Spark/JVM write.
- The benchmark invoked the pipeline with `watermark_seconds=300` and `window_seconds=300`; the 10k workload
  produced 0 late events under that watermark.
- Single run per benchmark size; 50k and 100k workloads were not executed.
