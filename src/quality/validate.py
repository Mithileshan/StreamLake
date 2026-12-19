"""Deterministic validation and normalization matching the Spark Silver rules.

Pure Python so the rules can be unit-tested without Spark. The Spark job expresses the
same ordered checks in SQL.
"""
from datetime import datetime
import json
import re

from src.schemas.constants import (
    AMOUNT_EVENTS,
    DEFAULT_CHANNEL,
    EVENT_TYPES,
    ORDER_EVENTS,
    PRODUCT_EVENTS,
    SESSION_EVENTS,
    SUPPORTED_SCHEMA_VERSIONS,
)

ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{4,80}$")


def parse_time(value):
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed


def is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def validate_event(raw, *, max_event_time=None, watermark_seconds=0):
    """Return (normalized, reason). reason is empty for a valid record.

    A valid event older than max_event_time - watermark_seconds is marked late=True.
    """
    try:
        obj = json.loads(raw)
    except (TypeError, ValueError):
        return None, "malformed_json"
    if not isinstance(obj, dict):
        return None, "malformed_json"
    event_id = obj.get("event_id")
    if not isinstance(event_id, str) or not event_id.strip():
        return None, "missing_event_id"
    if not ID_PATTERN.fullmatch(event_id):
        return None, "invalid_event_id"
    event_type = obj.get("event_type")
    if event_type not in EVENT_TYPES:
        return None, "unknown_event_type"
    event_time = parse_time(obj.get("event_time"))
    if event_time is None:
        return None, "invalid_event_time"
    version = obj.get("schema_version")
    if not is_int(version) or version not in SUPPORTED_SCHEMA_VERSIONS:
        return None, "unsupported_schema_version"
    customer_id = obj.get("customer_id")
    if not isinstance(customer_id, str) or not customer_id.strip():
        return None, "missing_customer_id"
    payload = obj.get("payload")
    if not isinstance(payload, dict):
        payload = {}
    channel = payload.get("channel")
    if version == 2 and (not isinstance(channel, str) or not channel.strip()):
        return None, "missing_channel_v2"
    order_id = obj.get("order_id")
    if event_type in ORDER_EVENTS and (not isinstance(order_id, str) or not order_id.strip()):
        return None, "missing_order_id"
    product_id = obj.get("product_id")
    if event_type in PRODUCT_EVENTS and (not isinstance(product_id, str) or not product_id.strip()):
        return None, "missing_product_id"
    session_id = obj.get("session_id")
    if event_type in SESSION_EVENTS and (not isinstance(session_id, str) or not session_id.strip()):
        return None, "missing_session_id"
    amount = payload.get("amount_cents")
    if event_type in AMOUNT_EVENTS and (not is_int(amount) or amount < 0):
        return None, "invalid_amount"
    quantity = payload.get("quantity")
    if event_type == "cart_add" and (not is_int(quantity) or quantity < 1):
        return None, "invalid_quantity"

    late = False
    if max_event_time is not None and watermark_seconds is not None:
        if (max_event_time - event_time).total_seconds() > watermark_seconds:
            late = True
    normalized = {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": obj["event_time"],
        "emitted_at": obj.get("emitted_at"),
        "schema_version": version,
        "customer_id": customer_id,
        "order_id": order_id if isinstance(order_id, str) and order_id.strip() else None,
        "product_id": product_id if isinstance(product_id, str) and product_id.strip() else None,
        "session_id": session_id if isinstance(session_id, str) and session_id.strip() else None,
        "amount_cents": amount if is_int(amount) else None,
        "quantity": quantity if is_int(quantity) else None,
        "currency": payload.get("currency") if isinstance(payload.get("currency"), str) else None,
        "channel": channel if isinstance(channel, str) and channel.strip() else DEFAULT_CHANNEL,
        "shipment_id": payload.get("shipment_id")
        if isinstance(payload.get("shipment_id"), str)
        else None,
        "late": late,
    }
    return normalized, ""
