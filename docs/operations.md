# StreamLake operations

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP` | `kafka:9092` | Kafka bootstrap server |
| `KAFKA_TOPIC` | `streamlake-events` | Source topic |
| `KAFKA_PARTITIONS` | `3` | Partitions created for the topic |
| `S3_ENDPOINT` | `http://localstack:4566` | S3-compatible endpoint |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` / `S3_REGION` | `test` / `test` / `us-east-1` | Local demonstration credentials |
| `S3_BUCKET` | `streamlake` | Bucket for Delta warehouse |
| `CHECKPOINT_ROOT` | `/data/checkpoints` | Streaming checkpoint root |
| `WATERMARK_SECONDS` | `300` | Late-event watermark |
| `WINDOW_SECONDS` | `300` | Event-time tumbling window size |
| `SPARK_MASTER` | `local[2]` | Spark master |
| `SPARK_SHUFFLE_PARTITIONS` | `4` | Spark shuffle partitions |
| `EVIDENCE_DIR` | `/data/evidence` | Exported evidence root |
| `SOURCE_COMMIT` | `unknown` | Commit hash recorded in benchmark output |

## Startup

```bash
docker compose build spark
docker compose up -d --wait kafka localstack
docker compose run --rm spark python -m tests.acceptance.acceptance   # optional deterministic smoke run
docker compose up -d --wait dashboard                                # http://127.0.0.1:18501
```

The dashboard expects exported files under `evidence/exports/<namespace>/`; run acceptance or a pipeline run
with the desired namespace before starting it.

## Running the pipeline

Individual jobs can be invoked from a Python session inside the Spark container:

```python
from src.config import Config
from src.streaming.jobs import build_spark, run_pipeline
from src.analytics.export import export_all

cfg = Config.from_env(namespace="demo")
spark = build_spark(cfg)
run_pipeline(spark, cfg)      # Bronze -> Silver -> Gold
export_all(spark, cfg)
spark.stop()
```

The namespace isolates warehouse paths, Kafka-independent table locations, checkpoints and exports so test or
demo runs do not collide.

## Failure recovery

- **Streaming query stopped or pod restarted:** rerun `run_bronze`, `run_silver`, `run_gold` with the same
  `namespace` and checkpoint root. The Kafka source checkpoint tracks committed offsets; Delta checkpoints
  track batch progress. Idempotent MERGEs keep Silver/Gold business records unique.
- **Reprocessing / replay:** republish the same messages to Kafka. With the existing checkpoint only new
  offsets are read by Bronze; Silver excludes existing `event_id`s from re-insertion; Gold recomputation is
  keyed by window and stable; duplicate counts in `event_stats` increase.
- **Full reprocess in a new namespace:** use a new namespace and republish messages; paths/checkpoints are
  isolated, so the old namespace remains available for comparison.
- **Quarantine triage:** inspect `warehouse/quarantine/events` or
  `evidence/exports/<namespace>/quarantine_sample.json`; each row carries `reason`, raw payload and Kafka
  coordinates. Fix the producer/schema or publish a corrected event.
- **Late data:** rows with `late=true` remain in Silver and are reported in `event_stats`; they do not change
  already-published Gold windows.

## Known operational limitations

- LocalStack runs with `PERSISTENCE=0` in the demo Compose file; object storage does not survive Compose
  project teardown. Kafka runs as a single KRaft broker without authentication.
- Spark runs as a single `local[2]` driver inside the container; there is no cluster mode or scheduler.
- The Gold layer uses `foreachBatch` recomputation, so cost grows with the number of affected windows.
