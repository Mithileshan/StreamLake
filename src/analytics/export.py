"""Export Delta Gold tables and layer counts to JSON for verification and dashboard."""
from datetime import date, datetime, timezone
import json
from pathlib import Path

from pyspark.sql import functions as F

from src.streaming.jobs import delta_exists


def _serialize(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    return value


def _rows(df):
    return [{key: _serialize(value) for key, value in row.asDict().items()} for row in df.collect()]


def export_all(spark, cfg):
    out = Path(cfg.evidence_dir) / "exports" / cfg.namespace
    out.mkdir(parents=True, exist_ok=True)
    tables = {
        "sales_windows": cfg.path("gold", "sales_windows"),
        "product_activity": cfg.path("gold", "product_activity"),
        "customer_conversion": cfg.path("gold", "customer_conversion"),
        "event_stats": cfg.path("gold", "event_stats"),
    }
    payload = {"namespace": cfg.namespace, "tables": {}}
    for name, path in tables.items():
        if delta_exists(spark, path):
            rows = _rows(spark.read.format("delta").load(path))
        else:
            rows = []
        payload["tables"][name] = rows
        (out / f"{name}.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")

    bronze = spark.read.format("delta").load(cfg.path("bronze"))
    silver = spark.read.format("delta").load(cfg.path("silver"))
    quarantine_path = cfg.path("quarantine", "events")
    quarantine = spark.read.format("delta").load(quarantine_path) if delta_exists(spark, quarantine_path) else None
    layers = {
        "bronze_rows": bronze.count(),
        "bronze_distinct_offsets": bronze.select("topic", "kafka_partition", "kafka_offset").distinct().count(),
        "silver_rows": silver.count(),
        "silver_late_rows": silver.filter(F.col("late")).count(),
        "quarantine_rows": quarantine.count() if quarantine is not None else 0,
    }
    reasons = {}
    if quarantine is not None:
        for row in quarantine.groupBy("reason").count().orderBy("reason").collect():
            reasons[row["reason"]] = row["count"]
        sample = _rows(
            quarantine.select(
                "reason", "kafka_partition", "kafka_offset", "raw_value", "rejected_at"
            ).orderBy(F.desc("rejected_at"), "kafka_offset").limit(20)
        )
        (out / "quarantine_sample.json").write_text(json.dumps(sample, indent=2), encoding="utf-8")
    stats = payload["tables"]["event_stats"]
    summary = {
        "namespace": cfg.namespace,
        "synthetic_data": True,
        "window_seconds": cfg.window_seconds,
        "watermark_seconds": cfg.watermark_seconds,
        "layers": layers,
        "quarantine_reasons": reasons,
        "processing_stats": {
            "batches": len(stats),
            "ingested": sum(r["ingested"] for r in stats),
            "valid": sum(r["valid"] for r in stats),
            "duplicates": sum(r["duplicates"] for r in stats),
            "quarantined": sum(r["quarantined"] for r in stats),
            "late": sum(r["late"] for r in stats),
            "new_valid": sum(r["new_valid"] for r in stats),
        },
        "table_row_counts": {name: len(rows) for name, rows in payload["tables"].items()},
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary, payload
