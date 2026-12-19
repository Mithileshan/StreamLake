"""Seeded synthetic e-commerce event generator and Kafka publisher.

All generated data is synthetic. Event timestamps are anchored to a fixed date so
acceptance windows are deterministic.
"""
import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

ANCHOR = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
EVENT_TYPES = (
    "page_view",
    "product_view",
    "cart_add",
    "order_created",
    "payment_captured",
    "refund_issued",
    "shipment_created",
)


def iso(seconds):
    return (ANCHOR + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def event(seed, name, event_type, seconds, *, version=1, channel="web",
          customer="cust-1", order=None, product=None, session=None,
          amount=None, quantity=None):
    payload = {"currency": "USD"}
    if channel is not None:
        payload["channel"] = channel
    if amount is not None:
        payload["amount_cents"] = amount
    if quantity is not None:
        payload["quantity"] = quantity
    return {
        "event_id": str(uuid5(NAMESPACE_URL, f"streamlake:{seed}:{name}"))[:36],
        "event_type": event_type,
        "event_time": iso(seconds),
        "emitted_at": iso(seconds),
        "schema_version": version,
        "customer_id": customer,
        "order_id": order,
        "product_id": product,
        "session_id": session,
        "payload": payload,
    }


def acceptance_workload(seed=11):
    """Fixed 34-message workload with labelled faults for deterministic acceptance.

    Valid unique events = 23 (21 within watermark, 2 late outside watermark).
    Duplicates (same event_id) = 3. Invalid records = 8 (2 malformed JSON,
    missing event_id, unknown type, unsupported schema version, invalid amount,
    missing order id, missing v2 channel).
    Event times are seconds after 00:00:00; watermark is 120 s and windows are 60 s.
    """
    seed = int(seed)
    valid = []

    def add(name, *args, **kwargs):
        valid.append((name, event(seed, name, *args, **kwargs)))

    add("e01", "page_view", 310, customer="c1", session="s1")
    add("e02", "product_view", 320, customer="c1", session="s1", product="p1")
    add("e03", "cart_add", 330, customer="c1", session="s1", product="p1", quantity=2)
    add("e04", "order_created", 340, customer="c1", session="s1", order="o1")
    add("e05", "payment_captured", 350, customer="c1", session="s1", order="o1", amount=5000)
    add("e06", "product_view", 315, customer="c3", session="s3", product="p2")
    add("e07", "order_created", 325, customer="c2", session="s2", order="o2")
    add("e08", "shipment_created", 335, customer="c2", session="s2", order="o2")
    add("e09", "order_created", 365, customer="c2", session="s2", order="o3")
    add("e10", "payment_captured", 375, customer="c2", session="s2", order="o3", amount=2500)
    add("e11", "cart_add", 370, customer="c3", session="s3", product="p2", quantity=1)
    add("e12", "refund_issued", 380, customer="c1", session="s1", order="o1", amount=1200)
    add("e13", "order_created", 385, customer="c3", session="s3", order="o4")
    add("e14", "payment_captured", 395, customer="c3", session="s3", order="o4", amount=3000)
    add("e15", "shipment_created", 400, customer="c1", session="s1", order="o1")
    add("e16", "order_created", 410, version=2, channel="mobile", customer="c1", session="s1", order="o5")
    add("e17", "payment_captured", 415, version=2, channel="mobile", customer="c1", session="s1", order="o5", amount=1500)
    add("e18", "order_created", 420, customer="c4", session="s4", order="o6")
    add("e19", "product_view", 419, customer="c4", session="s4", product="p1")
    # Out-of-order but within watermark (emitted after later events).
    add("e20", "product_view", 355, customer="c4", session="s4", product="p2")
    add("e21", "cart_add", 365, customer="c4", session="s4", product="p2", quantity=1)
    # Valid but outside the watermark (older than max event time minus 120 s).
    add("e22", "order_created", 10, customer="c5", session="s5", order="o7")
    add("e23", "payment_captured", 20, customer="c5", session="s5", order="o7", amount=900)

    messages = [json.dumps(obj, separators=(",", ":")) for _, obj in valid]
    # Order the messages so out-of-order events are emitted last, as delayed data would be.
    within_order = [i for i, (name, _) in enumerate(valid) if name not in ("e20", "e21", "e22", "e23")]
    tail_order = [i for i, (name, _) in enumerate(valid) if name in ("e20", "e21", "e22", "e23")]
    ordered = [messages[i] for i in within_order] + [messages[i] for i in tail_order]
    by_name = {name: msg for (name, _), msg in zip(valid, messages)}
    # Duplicates of existing event IDs.
    ordered += [by_name["e01"], by_name["e04"], by_name["e09"]]
    # Malformed JSON.
    ordered += ["{not valid json", '{"event_id": "evt-broken"']
    # Schema-invalid records.
    ordered.append(json.dumps({"event_type": "page_view", "event_time": iso(350),
                               "schema_version": 1, "customer_id": "c1"}))
    bad_type = event(seed, "bad-type", "mystery_event", 360, customer="c1", session="s1")
    ordered.append(json.dumps(bad_type))
    bad_version = event(seed, "bad-version", "order_created", 360, version=3,
                        customer="c1", session="s1", order="o9")
    ordered.append(json.dumps(bad_version))
    bad_amount = event(seed, "bad-amount", "payment_captured", 360, customer="c1",
                       session="s1", order="o9", amount=-100)
    ordered.append(json.dumps(bad_amount))
    missing_order = event(seed, "missing-order", "order_created", 360, customer="c1", session="s1")
    ordered.append(json.dumps(missing_order))
    missing_channel = event(seed, "missing-channel", "order_created", 360, version=2,
                            channel="", customer="c1", session="s1", order="o10")
    ordered.append(json.dumps(missing_channel))
    return {
        "messages": ordered,
        "design": {
            "total": len(ordered),
            "valid_unique": 23,
            "non_late": 21,
            "late_outside_watermark": 2,
            "duplicates": 3,
            "invalid": 8,
            "malformed_json": 2,
            "schema_invalid": 6,
            "out_of_order_within_watermark": 2,
        },
    }


def benchmark_workload(count, seed=42):
    """Generate count messages. Every 100 messages include 1 malformed, 1 invalid
    schema and 1 duplicate of an earlier message (approximately 1% each)."""
    rng = random.Random(seed)
    products = [f"prod-{i}" for i in range(1, 21)]
    customers = [f"cust-{i}" for i in range(1, 101)]
    messages = []
    valid_events = []
    for i in range(count):
        slot = i % 100
        if slot == 98:
            messages.append('{"event_id": broken')
            continue
        if slot == 99:
            messages.append(json.dumps({"event_id": f"bad-{seed}-{i}", "event_type": "unknown",
                                        "event_time": iso(i % 120), "schema_version": 1,
                                        "customer_id": "cust-1"}))
            continue
        if slot == 97 and valid_events:
            messages.append(rng.choice(valid_events))
            continue
        event_type = EVENT_TYPES[i % len(EVENT_TYPES)]
        customer = customers[i % len(customers)]
        session = f"sess-{i % 300}"
        product = products[i % len(products)] if event_type in ("product_view", "cart_add") else None
        order = f"order-{i}" if event_type in ("order_created", "payment_captured",
                                                "refund_issued", "shipment_created") else None
        amount = rng.randint(500, 9000) if event_type in ("payment_captured", "refund_issued") else None
        quantity = rng.randint(1, 3) if event_type == "cart_add" else None
        version = 2 if i % 11 == 0 else 1
        obj = event(seed, f"b{i}", event_type, 7 + (i * 7) % 120, version=version,
                    channel="mobile" if version == 2 else "web", customer=customer,
                    order=order, product=product, session=session, amount=amount, quantity=quantity)
        raw = json.dumps(obj, separators=(",", ":"))
        messages.append(raw)
        valid_events.append(raw)
    return messages


def publish(messages, bootstrap, topic, partitions=3):
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    metadata = admin.list_topics(timeout=15)
    if topic not in metadata.topics or metadata.topics[topic].error is not None:
        futures = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
        for future in futures.values():
            try:
                future.result(15)
            except Exception as exc:
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise
    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5, "batch.num.messages": 500})
    errors = []

    def delivered(err, msg):
        if err is not None:
            errors.append(str(err))

    for raw in messages:
        producer.produce(topic, value=raw.encode("utf-8"), callback=delivered)
    producer.flush(60)
    if errors:
        raise RuntimeError(f"Kafka delivery errors: {errors[:3]}")


def main():
    parser = argparse.ArgumentParser(description="Generate or publish synthetic StreamLake events")
    parser.add_argument("--events", type=int, default=10, choices=[10, 60, 34])
    parser.add_argument("--seed", type=int, default=11)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--kafka", action="store_true")
    parser.add_argument("--topic", default="streamlake-events")
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--partitions", type=int, default=3)
    args = parser.parse_args()
    if args.events == 34:
        messages = acceptance_workload(args.seed)["messages"]
    else:
        messages = benchmark_workload(args.events, args.seed)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text("\n".join(messages) + "\n", encoding="utf-8")
    if args.kafka:
        publish(messages, args.bootstrap, args.topic, args.partitions)
    print(f"prepared {len(messages)} synthetic messages")


if __name__ == "__main__":
    main()
