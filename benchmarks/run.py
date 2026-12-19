"""Reproducible StreamLake benchmark against the real Compose stack.

Measures producer delivery separately from end-to-end ingestion->Gold processing and
records correctness against the independent Python reference. Run inside the spark
container: python -m benchmarks.run --events 10000 --seed 42
"""
import argparse
from dataclasses import replace
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import time
import uuid

import boto3

from src.analytics.export import export_all
from src.config import Config
from src.producers.generator import benchmark_workload, publish
from src.streaming.jobs import (
    build_spark,
    run_bronze,
    run_gold,
    run_silver,
)
from tests.acceptance.acceptance import (
    compare_conversion,
    compare_product,
    compare_sales,
    ensure_bucket,
)
from tests.acceptance.reference import expected


def timed(fn):
    start = time.perf_counter()
    result = fn()
    return result, time.perf_counter() - start


def query_latency(spark, cfg, iterations=5):
    spark.sql(f"CREATE OR REPLACE TEMP VIEW gold_sales AS SELECT * FROM delta.`{cfg.path('gold', 'sales_windows')}`")
    spark.sql(f"CREATE OR REPLACE TEMP VIEW gold_product AS SELECT * FROM delta.`{cfg.path('gold', 'product_activity')}`")
    spark.sql(f"CREATE OR REPLACE TEMP VIEW gold_conversion AS SELECT * FROM delta.`{cfg.path('gold', 'customer_conversion')}`")
    queries = {
        "sales_totals": "SELECT SUM(orders) AS orders, SUM(gross_revenue_cents) AS gross, SUM(refund_cents) AS refunds, SUM(net_revenue_cents) AS net FROM gold_sales",
        "top_products": "SELECT product_id, SUM(views) AS views, SUM(carts) AS carts FROM gold_product GROUP BY product_id ORDER BY carts DESC, product_id LIMIT 10",
        "conversion_trend": "SELECT window_start, sessions, ordering_sessions, conversion_rate FROM gold_conversion ORDER BY window_start",
    }
    results = {}
    for name, sql in queries.items():
        samples = []
        for _ in range(iterations):
            start = time.perf_counter()
            spark.sql(sql).collect()
            samples.append((time.perf_counter() - start) * 1000)
        results[name] = {
            "iterations": iterations,
            "median_ms": round(statistics.median(samples), 2),
            "min_ms": round(min(samples), 2),
            "max_ms": round(max(samples), 2),
        }
    return results


def environment(cfg):
    def java_version():
        try:
            out = subprocess.run(["java", "-version"], capture_output=True, text=True, timeout=10)
            return (out.stderr or out.stdout).splitlines()[0]
        except Exception:
            return "unknown"
    memory_mb = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                memory_mb = round(int(line.split()[1]) / 1024)
    except Exception:
        pass
    import delta
    import pyspark
    return {
        "commit": cfg.source_commit,
        "execution_environment": "docker-compose runner container",
        "os": platform.platform(),
        "hostname": platform.node(),
        "cpu_count": os.cpu_count(),
        "memory_mb": memory_mb,
        "python": sys.version.split()[0],
        "pyspark": pyspark.__version__,
        "delta_spark": getattr(delta, "__version__", "3.2.1"),
        "java": java_version(),
        "spark_master": cfg.spark_master,
        "spark_shuffle_partitions": cfg.shuffle_partitions,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--partitions", type=int, default=3)
    args = parser.parse_args()
    tag = uuid.uuid4().hex[:8]
    base = Config.from_env()
    cfg = replace(
        base,
        namespace=f"benchmark-{args.events}-{args.seed}-{tag}",
        topic=f"streamlake-benchmark-{tag}",
        partitions=args.partitions,
    )
    ensure_bucket(cfg)
    messages = benchmark_workload(args.events, seed=args.seed)
    want = expected(messages, cfg.watermark_seconds, cfg.window_seconds)
    spark = build_spark(cfg)
    try:
        evidence_dir = Path(cfg.evidence_dir)
        evidence_dir.mkdir(parents=True, exist_ok=True)
        t_end_to_end_start = time.perf_counter()
        _, produce_seconds = timed(lambda: publish(messages, cfg.kafka_bootstrap, cfg.topic, cfg.partitions))
        produced_at = time.perf_counter()
        _, bronze_seconds = timed(lambda: run_bronze(spark, cfg))
        _, silver_seconds = timed(lambda: run_silver(spark, cfg))
        _, gold_seconds = timed(lambda: run_gold(spark, cfg))
        gold_finished = time.perf_counter()
        end_to_end_seconds = gold_finished - t_end_to_end_start
        latency = query_latency(spark, cfg)
        summary, payload = export_all(spark, cfg)
        sales_ok, sales_detail = compare_sales(payload["tables"]["sales_windows"], want["gold_sales_windows"])
        product_ok, product_detail = compare_product(payload["tables"]["product_activity"], want["gold_product_activity"])
        conversion_ok, conversion_detail = compare_conversion(
            payload["tables"]["customer_conversion"], want["gold_customer_conversion"]
        )
        stats = summary["processing_stats"]
        actual_silver = spark.read.format("delta").load(cfg.path("silver")).count()
        correctness = {
            "silver_rows_match_reference": actual_silver == want["valid_unique"],
            "expected_valid_unique": want["valid_unique"],
            "actual_silver_rows": actual_silver,
            "expected_duplicates": want["duplicates"],
            "actual_duplicates": stats["duplicates"],
            "duplicates_match_reference": stats["duplicates"] == want["duplicates"],
            "expected_quarantined": want["quarantined"],
            "actual_quarantined": stats["quarantined"],
            "quarantined_match_reference": stats["quarantined"] == want["quarantined"]
            and summary["quarantine_reasons"] == want["quarantine_reasons"],
            "expected_late": want["late_outside_watermark"],
            "actual_late": summary["layers"]["silver_late_rows"],
            "late_match_reference": summary["layers"]["silver_late_rows"] == want["late_outside_watermark"],
            "gold_sales_match_reference": sales_ok,
            "gold_product_match_reference": product_ok,
            "gold_conversion_match_reference": conversion_ok,
        }
        correctness["all_passed"] = all(
            value for key, value in correctness.items() if isinstance(value, bool)
        )

        # Recovery / incremental rerun: replay a 10% subset and verify idempotency.
        subset = messages[: max(1, args.events // 10)]
        _, recovery_seconds = timed(lambda: (
            publish(subset, cfg.kafka_bootstrap, cfg.topic, cfg.partitions),
            run_bronze(spark, cfg),
            run_silver(spark, cfg),
            run_gold(spark, cfg),
        ))
        summary2, payload2 = export_all(spark, cfg)
        recovery = {
            "replayed_messages": len(subset),
            "recovery_seconds_including_replay": round(recovery_seconds, 3),
            "silver_rows_after_replay": spark.read.format("delta").load(cfg.path("silver")).count(),
            "gold_unchanged_after_replay": (
                payload2["tables"]["sales_windows"] == payload["tables"]["sales_windows"]
                and payload2["tables"]["product_activity"] == payload["tables"]["product_activity"]
                and payload2["tables"]["customer_conversion"] == payload["tables"]["customer_conversion"]
            ),
            "duplicates_after_replay": summary2["processing_stats"]["duplicates"],
        }
        result = {
            "project": "StreamLake",
            "synthetic_data": True,
            "dataset_seed": args.seed,
            "workload_size_events": args.events,
            "kafka_partitions": args.partitions,
            "repetitions": 1,
            "watermark_seconds": cfg.watermark_seconds,
            "window_seconds": cfg.window_seconds,
            "environment": environment(cfg),
            "measurements": {
                "events_produced": len(messages),
                "producer_delivery_seconds": round(produce_seconds, 3),
                "producer_only_throughput_eps": round(len(messages) / produce_seconds, 1) if produce_seconds else None,
                "bronze_ingestion_seconds": round(bronze_seconds, 3),
                "silver_processing_seconds": round(silver_seconds, 3),
                "gold_processing_seconds": round(gold_seconds, 3),
                "end_to_end_seconds": round(end_to_end_seconds, 3),
                "end_to_end_throughput_eps": round(len(messages) / end_to_end_seconds, 1)
                if end_to_end_seconds
                else None,
                "processing_completion_to_gold_commit_seconds": round(gold_finished - produced_at, 3),
                "events_ingested_bronze": summary["layers"]["bronze_rows"],
                "valid_unique_silver_records": summary["layers"]["silver_rows"],
                "duplicate_records": stats["duplicates"],
                "quarantined_records": stats["quarantined"],
                "late_records": summary["layers"]["silver_late_rows"],
                "gold_query_latency": latency,
                "recovery": recovery,
            },
            "correctness": correctness,
            "details": {"sales": sales_detail, "product": product_detail, "conversion": conversion_detail},
            "limitations": [
                "Synthetic workload only; not customer traffic and not production-scale evidence.",
                "Single-node Spark local[2] in Docker; Kafka single broker with one partition per topic partition.",
                "Sustained throughput is not measured; values are for a single batch workload.",
                "Exactly-once processing is not claimed; writes are idempotent by Kafka offset, event_id and Gold key.",
                "Workload sizes 50,000 and 100,000 are supported by the CLI but only the size shown above was executed on this runner.",
            ],
        }
        if not correctness["all_passed"]:
            result["correctness_failures"] = {
                "sales": sales_detail, "product": product_detail, "conversion": conversion_detail,
            }
        out = evidence_dir / "benchmark.json"
        out.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(json.dumps({"events": args.events, "end_to_end_seconds": round(end_to_end_seconds, 3),
                          "throughput_eps": result["measurements"]["end_to_end_throughput_eps"],
                          "correctness": correctness["all_passed"]}, indent=2))
        if not correctness["all_passed"]:
            raise SystemExit("Benchmark correctness failed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
