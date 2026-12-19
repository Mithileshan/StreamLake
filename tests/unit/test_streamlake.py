import json

from src.producers.generator import acceptance_workload, benchmark_workload
from src.quality.validate import validate_event
from tests.acceptance.reference import expected


def test_generator_is_deterministic_and_labelled():
    first = acceptance_workload(11)
    second = acceptance_workload(11)
    assert first["messages"] == second["messages"]
    assert first["design"]["total"] == len(first["messages"]) == 34
    result = expected(first["messages"], watermark_seconds=120, window_seconds=60)
    design = first["design"]
    assert result["valid_unique"] == design["valid_unique"] == 23
    assert result["duplicates"] == design["duplicates"] == 3
    assert result["quarantined"] == design["invalid"] == 8
    assert result["quarantine_reasons"]["malformed_json"] == 2
    assert result["late_outside_watermark"] == design["late_outside_watermark"] == 2
    assert result["non_late"] == design["non_late"] == 21


def test_reference_business_totals_are_windowed_and_exclude_late_events():
    workload = acceptance_workload(11)
    result = expected(workload["messages"], watermark_seconds=120, window_seconds=60)
    sales = result["gold_sales_windows"]
    assert sorted(sales) == [
        "2026-01-01T00:05:00Z", "2026-01-01T00:06:00Z", "2026-01-01T00:07:00Z",
    ]
    assert sum(row["orders"] for row in sales.values()) == 6
    assert sum(row["gross_revenue_cents"] for row in sales.values()) == 12000
    assert sum(row["refund_cents"] for row in sales.values()) == 1200
    assert sum(row["net_revenue_cents"] for row in sales.values()) == 10800
    # Late events (order o7 and its 900-cent payment) are in Silver but not in Gold.
    assert result["gold_sales_windows"]["2026-01-01T00:07:00Z"]["orders"] == 1
    product = result["gold_product_activity"]
    assert product["2026-01-01T00:05:00Z|p2"]["views"] == 2
    assert product["2026-01-01T00:05:00Z|p2"]["carts"] == 0
    assert product["2026-01-01T00:06:00Z|p2"]["carts"] == 2
    assert product["2026-01-01T00:06:00Z|p2"]["units"] == 2
    conversion = result["gold_customer_conversion"]
    assert sorted(conversion) == [
        "2026-01-01T00:05:00Z", "2026-01-01T00:06:00Z", "2026-01-01T00:07:00Z",
    ]
    assert conversion["2026-01-01T00:05:00Z"]["sessions"] == 4
    assert conversion["2026-01-01T00:05:00Z"]["ordering_sessions"] == 2
    assert conversion["2026-01-01T00:06:00Z"]["ordering_sessions"] == 3
    assert conversion["2026-01-01T00:07:00Z"]["sessions"] == 1


def test_validator_returns_first_reason_and_normalizes():
    workload = acceptance_workload(11)
    reasons = {}
    for raw in workload["messages"]:
        _, reason = validate_event(raw, max_event_time=None, watermark_seconds=120)
        if reason:
            reasons[reason] = reasons.get(reason, 0) + 1
    assert reasons == {
        "malformed_json": 2,
        "missing_event_id": 1,
        "unknown_event_type": 1,
        "unsupported_schema_version": 1,
        "invalid_amount": 1,
        "missing_order_id": 1,
        "missing_channel_v2": 1,
    }
    v1 = json.dumps({
        "event_id": "evt-0001", "event_type": "order_created",
        "event_time": "2026-01-01T00:00:00Z", "schema_version": 1,
        "customer_id": "c1", "order_id": "o1", "session_id": "s1",
        "payload": {},
    })
    normalized, reason = validate_event(v1)
    assert reason == "" and normalized["channel"] == "unspecified"
    v2 = json.dumps({
        "event_id": "evt-0002", "event_type": "order_created",
        "event_time": "2026-01-01T00:00:00Z", "schema_version": 2,
        "customer_id": "c1", "order_id": "o1", "session_id": "s1",
        "payload": {"channel": "mobile"},
    })
    normalized, reason = validate_event(v2)
    assert reason == "" and normalized["channel"] == "mobile"


def test_late_classification_uses_watermark_boundary():
    raw = json.dumps({
        "event_id": "evt-0003", "event_type": "page_view",
        "event_time": "2026-01-01T00:05:00Z", "schema_version": 1,
        "customer_id": "c1", "session_id": "s1", "payload": {},
    })
    from datetime import datetime, timezone
    max_time = datetime(2026, 1, 1, 0, 7, 0, tzinfo=timezone.utc)
    normalized, reason = validate_event(raw, max_event_time=max_time, watermark_seconds=120)
    assert reason == "" and normalized["late"] is False  # exactly at boundary
    older = raw.replace("evt-0003", "evt-0004").replace("00:05:00", "00:04:59")
    normalized, reason = validate_event(older, max_event_time=max_time, watermark_seconds=120)
    assert reason == "" and normalized["late"] is True


def test_benchmark_workload_size_and_fault_rates():
    messages = benchmark_workload(1000, seed=5)
    assert len(messages) == 1000
    result = expected(messages, watermark_seconds=300, window_seconds=300)
    assert result["ingested"] == 1000
    assert result["duplicates"] == 10
    assert result["quarantine_reasons"].get("malformed_json") == 10
    assert result["quarantine_reasons"].get("unknown_event_type") == 10
    assert result["late_outside_watermark"] == 0
    assert result["valid_unique"] + result["duplicates"] + result["quarantined"] == 1000
