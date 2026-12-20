"""Deterministic end-to-end acceptance verification against real Kafka, Spark, Delta
Lake and S3-compatible object storage. Invoked inside the spark container by CI:

    python -m tests.acceptance.acceptance
"""
from dataclasses import replace
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
import uuid

import boto3

from src.analytics.export import export_all
from src.config import Config
from src.producers.generator import acceptance_workload, publish
from src.streaming.jobs import (
    build_spark,
    delta_exists,
    run_bronze,
    run_gold,
    run_silver,
    start_bronze,
)
from tests.acceptance.reference import expected


def ensure_bucket(cfg):
    client = boto3.client(
        "s3",
        endpoint_url=cfg.s3_endpoint,
        aws_access_key_id=cfg.s3_access_key,
        aws_secret_access_key=cfg.s3_secret_key,
        region_name=cfg.s3_region,
    )
    deadline = time.monotonic() + 60
    error = None
    while time.monotonic() < deadline:
        try:
            try:
                client.head_bucket(Bucket=cfg.bucket)
            except Exception:
                client.create_bucket(Bucket=cfg.bucket)
            return
        except Exception as exc:
            error = exc
            time.sleep(2)
    raise RuntimeError(f"S3 bucket could not be created: {error}")


def normalize_ts(value):
    if value is None:
        return None
    return value.replace("+00:00", "Z")


def compare_sales(actual, expected_rows):
    actual_map = {
        normalize_ts(row["window_start"]): row for row in actual
    }
    if set(actual_map) != set(expected_rows):
        return False, {"missing": sorted(set(expected_rows) - set(actual_map)),
                       "extra": sorted(set(actual_map) - set(expected_rows))}
    mismatches = {}
    for key, want in expected_rows.items():
        got = actual_map[key]
        for field in ("orders", "gross_revenue_cents", "refund_cents", "net_revenue_cents"):
            if int(got[field]) != int(want[field]):
                mismatches[f"{key}.{field}"] = [want[field], got[field]]
    return not mismatches, mismatches


def compare_product(actual, expected_rows):
    actual_map = {
        f"{normalize_ts(r['window_start'])}|{r['product_id']}": r for r in actual
    }
    if set(actual_map) != set(expected_rows):
        return False, {"missing": sorted(set(expected_rows) - set(actual_map)),
                       "extra": sorted(set(actual_map) - set(expected_rows))}
    mismatches = {}
    for key, want in expected_rows.items():
        got = actual_map[key]
        for field in ("views", "carts", "units"):
            if int(got[field]) != int(want[field]):
                mismatches[f"{key}.{field}"] = [want[field], got[field]]
    return not mismatches, mismatches


def compare_conversion(actual, expected_rows):
    actual_map = {normalize_ts(r["window_start"]): r for r in actual}
    if set(actual_map) != set(expected_rows):
        return False, {"missing": sorted(set(expected_rows) - set(actual_map)),
                       "extra": sorted(set(actual_map) - set(expected_rows))}
    mismatches = {}
    for key, want in expected_rows.items():
        got = actual_map[key]
        for field in ("sessions", "ordering_sessions", "orders"):
            if int(got[field]) != int(want[field]):
                mismatches[f"{key}.{field}"] = [want[field], got[field]]
        if abs(float(got["conversion_rate"]) - float(want["conversion_rate"])) > 1e-6:
            mismatches[f"{key}.conversion_rate"] = [want["conversion_rate"], got["conversion_rate"]]
    return not mismatches, mismatches


def main():
    base = Config.from_env()
    tag = uuid.uuid4().hex[:8]
    cfg = replace(
        base,
        namespace=f"acceptance-{tag}",
        topic=f"streamlake-acceptance-{tag}",
        watermark_seconds=120,
        window_seconds=60,
    )
    ensure_bucket(cfg)
    workload = acceptance_workload(11)
    messages = workload["messages"]
    design = workload["design"]
    want = expected(messages, cfg.watermark_seconds, cfg.window_seconds)
    evidence = {
        "namespace": cfg.namespace,
        "synthetic_data": True,
        "workload_design": design,
        "watermark_seconds": cfg.watermark_seconds,
        "window_seconds": cfg.window_seconds,
        "expected": {
            "ingested": want["ingested"],
            "valid_unique": want["valid_unique"],
            "non_late": want["non_late"],
            "late_outside_watermark": want["late_outside_watermark"],
            "duplicates": want["duplicates"],
            "quarantined": want["quarantined"],
            "quarantine_reasons": want["quarantine_reasons"],
            "sales_windows": want["gold_sales_windows"],
        },
        "checks": {},
    }
    spark = build_spark(cfg)
    try:
        publish(messages, cfg.kafka_bootstrap, cfg.topic, cfg.partitions)

        # Stop the stream after a small committed micro-batch (3 records), before all
        # 34 messages are ingested, then restart from the same checkpoint.
        first = start_bronze(spark, cfg, processing_time="10 seconds", max_offsets=3)
        deadline = time.monotonic() + 90
        partial = 0
        while time.monotonic() < deadline:
            if delta_exists(spark, cfg.path("bronze")):
                partial = spark.read.format("delta").load(cfg.path("bronze")).count()
                if partial > 0:
                    break
            time.sleep(0.2)
        first.stop()
        first.awaitTermination(30)
        partial_at_stop = spark.read.format("delta").load(cfg.path("bronze")).count() if delta_exists(spark, cfg.path("bronze")) else 0
        run_bronze(spark, cfg)
        bronze = spark.read.format("delta").load(cfg.path("bronze"))
        bronze_rows = bronze.count()
        distinct_offsets = bronze.select("topic", "kafka_partition", "kafka_offset").distinct().count()
        evidence["recovery"] = {
            "bronze_rows_after_interrupt": partial_at_stop,
            "bronze_rows_after_restart": bronze_rows,
            "bronze_distinct_offsets_after_restart": distinct_offsets,
            "interrupted_mid_ingestion": 0 < partial_at_stop < len(messages),
            "stop_point": "after partial committed Bronze micro-batch, before remaining Kafka offsets were consumed",
        }
        evidence["checks"]["bronze_ingests_all_produced_once"] = (
            bronze_rows == len(messages) and distinct_offsets == len(messages)
        )

        # Inject a failure after Silver business rows and event_stats are written,
        # but before foreachBatch returns and the checkpoint commits. The retry must
        # recover without duplicate Silver rows or duplicate stats for the batch.
        os.environ["STREAMLAKE_INJECT_SILVER_FAILURE"] = "1"
        silver_failure_raised = False
        silver_failure_type = None
        try:
            run_silver(spark, cfg)
        except Exception as exc:
            silver_failure_raised = True
            silver_failure_type = type(exc).__name__
        finally:
            os.environ.pop("STREAMLAKE_INJECT_SILVER_FAILURE", None)
        stats_path = cfg.path("gold", "event_stats")
        stats_before_retry = spark.read.format("delta").load(stats_path).count() if delta_exists(spark, stats_path) else 0
        run_silver(spark, cfg)
        stats_rows = spark.read.format("delta").load(stats_path).select("layer", "batch_id").collect()
        stats_pairs = [(row["layer"], row["batch_id"]) for row in stats_rows]
        evidence["silver_failure_injection"] = {
            "failure_raised": silver_failure_raised,
            "failure_type": silver_failure_type,
            "stats_rows_after_failed_batch": stats_before_retry,
            "stats_rows_after_restart": len(stats_pairs),
            "distinct_stats_keys": len(set(stats_pairs)),
        }
        evidence["checks"]["silver_mid_batch_failure_recovered_without_duplicate_stats"] = (
            silver_failure_raised and stats_before_retry >= 1
            and len(stats_pairs) == len(set(stats_pairs))
        )
        run_gold(spark, cfg)
        summary, payload = export_all(spark, cfg)
        actual_silver = sorted(
            row["event_id"]
            for row in spark.read.format("delta").load(cfg.path("silver")).select("event_id").collect()
        )
        evidence["run1"] = {
            "summary": summary,
            "silver_count": len(actual_silver),
            "expected_silver_count": len(want["silver_event_ids"]),
        }
        sales_ok, sales_detail = compare_sales(payload["tables"]["sales_windows"], want["gold_sales_windows"])
        product_ok, product_detail = compare_product(
            payload["tables"]["product_activity"], want["gold_product_activity"]
        )
        conversion_ok, conversion_detail = compare_conversion(
            payload["tables"]["customer_conversion"], want["gold_customer_conversion"]
        )
        checks = evidence["checks"]
        checks["silver_event_ids_match_independent_reference"] = actual_silver == want["silver_event_ids"]
        checks["silver_late_rows"] = summary["layers"]["silver_late_rows"] == want["late_outside_watermark"]
        checks["quarantine_reasons_match_reference"] = (
            summary["quarantine_reasons"] == want["quarantine_reasons"]
            and summary["layers"]["quarantine_rows"] == want["quarantined"]
        )
        stats = summary["processing_stats"]
        checks["silver_stats_counts"] = (
            stats["ingested"] == want["ingested"]
            and stats["valid"] == want["valid_unique"] + want["duplicates"]
            and stats["duplicates"] == want["duplicates"]
            and stats["quarantined"] == want["quarantined"]
            and stats["new_valid"] == want["valid_unique"]
        )
        checks["gold_sales_windows_match_reference"] = sales_ok
        checks["gold_product_activity_matches_reference"] = product_ok
        checks["gold_customer_conversion_matches_reference"] = conversion_ok
        evidence["details"] = {
            "sales": sales_detail,
            "product": product_detail,
            "conversion": conversion_detail,
        }
        gold_before = {
            "sales": payload["tables"]["sales_windows"],
            "product": payload["tables"]["product_activity"],
            "conversion": payload["tables"]["customer_conversion"],
        }

        # Replay the exact same records through the pipeline with existing checkpoints.
        publish(messages, cfg.kafka_bootstrap, cfg.topic, cfg.partitions)
        run_bronze(spark, cfg)
        run_silver(spark, cfg)
        run_gold(spark, cfg)
        summary2, payload2 = export_all(spark, cfg)
        replay_silver = spark.read.format("delta").load(cfg.path("silver")).count()
        gold_after = {
            "sales": payload2["tables"]["sales_windows"],
            "product": payload2["tables"]["product_activity"],
            "conversion": payload2["tables"]["customer_conversion"],
        }
        checks["replay_does_not_duplicate_business_records"] = (
            replay_silver == len(want["silver_event_ids"])
            and summary2["layers"]["bronze_rows"] == 2 * len(messages)
            and gold_after == gold_before
        )
        checks["replay_increments_duplicate_stats"] = (
            summary2["processing_stats"]["duplicates"]
            >= summary["processing_stats"]["duplicates"] + len(want["silver_event_ids"])
        )
        evidence["replay"] = {
            "bronze_rows": summary2["layers"]["bronze_rows"],
            "silver_rows": replay_silver,
            "gold_unchanged": gold_after == gold_before,
            "stats": summary2["processing_stats"],
        }

        failed = [name for name, ok in checks.items() if not ok]
        evidence["passed"] = not failed
        evidence["failed_checks"] = failed
        out = Path(cfg.evidence_dir) / "acceptance.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
        print(json.dumps({"passed": not failed, "failed": failed, "checks": len(checks)}, indent=2))
        if failed:
            raise SystemExit(f"Acceptance failed: {failed}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
