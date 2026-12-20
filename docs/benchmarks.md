# StreamLake benchmarks

## Method

`benchmarks/run.py` publishes a seeded synthetic event workload (`--events`, default 10,000; `--seed`, default
42) to Kafka with the configured partitions, then runs Bronze, Silver and Gold and exports results. It records
the execution environment, dataset seed, workload size, partition settings, repetitions (1), durations,
throughput and correctness against the independent reference calculator in `tests/acceptance/reference.py`.
Producer-only delivery duration is reported separately and is **not** used as pipeline throughput.

The measured workload is synthetic and not customer traffic. `local[2]` single-node Spark, one Kafka broker
and LocalStack S3 limit the applicability of these numbers to larger deployments.

## Latest measured result (GitHub-hosted runner)

From `benchmarks/results_10000_events.json` (CI run at commit `3a61c42f9ad42643d8e5f93068fccf96298ddfd5`):

- Environment: GitHub-hosted ubuntu-latest Docker Compose runner, Linux x86_64, 4 CPUs, 15,982 MB RAM,
  Python 3.11.18, PySpark 3.5.5, Delta 3.2.1, OpenJDK 17, Spark master `local[2]`, shuffle partitions 4.
- Workload: 10,000 synthetic events, seed 42, Kafka topic with 3 partitions, watermark 300 s, window 300 s,
  1 repetition.

| Measurement | Result |
| --- | --- |
| Events produced | 10,000 |
| Producer delivery duration | 1.300 s (7,692.2 events/s producer-only) |
| Bronze ingestion duration | 7.337 s |
| Silver processing duration | 11.145 s |
| Gold processing duration | 11.567 s |
| End-to-end duration (produced → Gold commit) | 31.35 s |
| End-to-end throughput | 319.0 events/s |
| Events ingested in Bronze | 10,000 |
| Valid unique Silver records | 9,700 |
| Duplicates | 100 |
| Quarantined | 200 |
| Late | 0 |
| Gold query median latency — `sales_totals` (5 iterations) | 367.67 ms (min 272.15, max 1754.14) |
| Gold query median latency — `top_products` (5 iterations) | 308.79 ms (min 251.35, max 1221.37) |
| Gold query median latency — `conversion_trend` (5 iterations) | 298.97 ms (min 258.54, max 1169.74) |
| Recovery: replay 1,000 messages including processing | 9.564 s |
| Silver rows after replay | 9,700 (unchanged) |
| Gold unchanged after replay | true |
| Duplicates counted after replay | 1,080 |

Correctness: Silver rows match reference (9,700), duplicates match (100), quarantine matches (200), late matches
(0), and Gold sales/product/conversion aggregates match the independent reference (`all_passed=true`).

## Workload sizes

The CLI supports `--events 10000`, `50000` and `100000`. Only 10,000 was executed on this runner; 50,000 and
100,000 are not measured and should be run on a larger runner before quoting throughput at those sizes.

## Limitations

- Synthetic single-batch workload; not sustained streaming throughput.
- Single repetition; no variance analysis.
- Late events were 0 at the 300 s watermark for this workload, so late handling was measured in acceptance
  instead (2 late events at 120 s watermark).
- Gold query latency was measured inside the same Spark session over a 10,000-event dataset.
