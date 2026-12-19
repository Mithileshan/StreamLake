"""Independent reference calculator for acceptance and benchmark expectations.

Deliberately does not import StreamLake validation or Spark transformation code.
It applies the documented business rules to the raw synthetic messages and computes
expected layer counts and Gold aggregates directly in Python.
"""
from collections import defaultdict
from datetime import datetime, timezone
import json
import re

ID = re.compile(r"^[A-Za-z0-9_-]{4,80}$")
EVENT_TYPES = {
    "page_view", "product_view", "cart_add", "order_created",
    "payment_captured", "refund_issued", "shipment_created",
}
ORDER = {"order_created", "payment_captured", "refund_issued", "shipment_created"}
PRODUCT = {"product_view", "cart_add"}
SESSION = {"page_view", "product_view", "cart_add", "order_created"}
AMOUNT = {"payment_captured", "refund_issued"}


def timestamp(value):
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.astimezone(timezone.utc)


def integer(value):
    return isinstance(value, int) and not isinstance(value, bool)


def check(raw):
    try:
        obj = json.loads(raw)
    except Exception:
        return None, "malformed_json"
    if not isinstance(obj, dict):
        return None, "malformed_json"
    if not isinstance(obj.get("event_id"), str) or not obj["event_id"].strip():
        return None, "missing_event_id"
    if not ID.fullmatch(obj["event_id"]):
        return None, "invalid_event_id"
    if obj.get("event_type") not in EVENT_TYPES:
        return None, "unknown_event_type"
    when = timestamp(obj.get("event_time"))
    if when is None:
        return None, "invalid_event_time"
    if not integer(obj.get("schema_version")) or obj["schema_version"] not in (1, 2):
        return None, "unsupported_schema_version"
    if not isinstance(obj.get("customer_id"), str) or not obj["customer_id"].strip():
        return None, "missing_customer_id"
    payload = obj.get("payload") if isinstance(obj.get("payload"), dict) else {}
    channel = payload.get("channel")
    if obj["schema_version"] == 2 and (not isinstance(channel, str) or not channel.strip()):
        return None, "missing_channel_v2"
    if obj["event_type"] in ORDER and (not isinstance(obj.get("order_id"), str) or not obj["order_id"].strip()):
        return None, "missing_order_id"
    if obj["event_type"] in PRODUCT and (not isinstance(obj.get("product_id"), str) or not obj["product_id"].strip()):
        return None, "missing_product_id"
    if obj["event_type"] in SESSION and (not isinstance(obj.get("session_id"), str) or not obj["session_id"].strip()):
        return None, "missing_session_id"
    amount = payload.get("amount_cents")
    if obj["event_type"] in AMOUNT and (not integer(amount) or amount < 0):
        return None, "invalid_amount"
    quantity = payload.get("quantity")
    if obj["event_type"] == "cart_add" and (not integer(quantity) or quantity < 1):
        return None, "invalid_quantity"
    return {
        "event_id": obj["event_id"],
        "event_type": obj["event_type"],
        "event_time": when,
        "customer_id": obj["customer_id"],
        "order_id": obj.get("order_id"),
        "product_id": obj.get("product_id"),
        "session_id": obj.get("session_id"),
        "amount_cents": amount if integer(amount) else 0,
        "quantity": quantity if integer(quantity) else 0,
        "channel": channel if isinstance(channel, str) and channel.strip() else "unspecified",
    }, ""


def window_start(ts, window_seconds):
    epoch = int(ts.timestamp())
    return datetime.fromtimestamp(epoch - epoch % window_seconds, tz=timezone.utc)


def expected(raw_messages, watermark_seconds, window_seconds):
    """Return expected counts, quarantine reasons, Silver rows and Gold datasets."""
    parsed = []
    reasons = defaultdict(int)
    valid_rows = []
    seen = set()
    duplicates = 0
    ingested = len(raw_messages)
    for raw in raw_messages:
        row, reason = check(raw)
        if reason:
            reasons[reason] += 1
            parsed.append(None)
            continue
        parsed.append(row)
    valid_objects = [r for r in parsed if r is not None]
    max_time = max((r["event_time"] for r in valid_objects), default=None)
    for row in valid_objects:
        if row["event_id"] in seen:
            duplicates += 1
            continue
        seen.add(row["event_id"])
        late = bool(max_time and (max_time - row["event_time"]).total_seconds() > watermark_seconds)
        row = {**row, "late": late, "window": window_start(row["event_time"], window_seconds)}
        valid_rows.append(row)
    gold_rows = [r for r in valid_rows if not r["late"]]

    sales = defaultdict(lambda: {"orders": 0, "gross_revenue_cents": 0, "refund_cents": 0})
    product = defaultdict(lambda: {"views": 0, "carts": 0, "units": 0})
    sessions = defaultdict(set)
    ordering_sessions = defaultdict(set)
    orders = defaultdict(int)
    for row in gold_rows:
        key = row["window"].strftime("%Y-%m-%dT%H:%M:%SZ")
        if row["event_type"] == "order_created":
            sales[key]["orders"] += 1
            orders[key] += 1
            ordering_sessions[key].add(row["session_id"])
        elif row["event_type"] == "payment_captured":
            sales[key]["gross_revenue_cents"] += row["amount_cents"]
        elif row["event_type"] == "refund_issued":
            sales[key]["refund_cents"] += row["amount_cents"]
        if row["session_id"]:
            sessions[key].add(row["session_id"])
        if row["event_type"] == "product_view":
            product[(key, row["product_id"])]["views"] += 1
        elif row["event_type"] == "cart_add":
            entry = product[(key, row["product_id"])]
            entry["carts"] += 1
            entry["units"] += row["quantity"]
    sales_out = {
        key: {
            "window_start": key,
            "window_end": datetime.fromtimestamp(
                datetime.fromisoformat(key.replace("Z", "+00:00")).timestamp() + window_seconds,
                tz=timezone.utc,
            ).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "orders": value["orders"],
            "gross_revenue_cents": value["gross_revenue_cents"],
            "refund_cents": value["refund_cents"],
            "net_revenue_cents": value["gross_revenue_cents"] - value["refund_cents"],
        }
        for key, value in sales.items()
    }
    for key in orders:
        sales_out[key]["orders"] = orders[key]
    product_out = {
        f"{key[0]}|{key[1]}": {
            "window_start": key[0], "product_id": key[1],
            "views": value["views"], "carts": value["carts"], "units": value["units"],
        }
        for key, value in product.items()
    }
    conversion_out = {}
    for key in sessions:
        count = len(sessions[key])
        ordering = len(ordering_sessions[key])
        conversion_out[key] = {
            "window_start": key,
            "sessions": count,
            "ordering_sessions": ordering,
            "orders": orders[key],
            "conversion_rate": round(ordering / count, 6) if count else 0.0,
        }
    return {
        "ingested": ingested,
        "valid_unique": len(valid_rows),
        "non_late": len(gold_rows),
        "late_outside_watermark": sum(1 for r in valid_rows if r["late"]),
        "duplicates": duplicates,
        "quarantined": sum(reasons.values()),
        "quarantine_reasons": dict(sorted(reasons.items())),
        "silver_event_ids": sorted(r["event_id"] for r in valid_rows),
        "gold_sales_windows": dict(sorted(sales_out.items())),
        "gold_product_activity": dict(sorted(product_out.items())),
        "gold_customer_conversion": dict(sorted(conversion_out.items())),
    }
