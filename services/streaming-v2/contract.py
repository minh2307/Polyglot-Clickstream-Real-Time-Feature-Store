"""The versioned Kafka contract and v1 trending weights."""

from datetime import datetime, timedelta, timezone
import json
import re

TOPIC = "clickstream.events.v1"
DLQ_TOPIC = "clickstream.events.dlq.v1"
PARTITIONS = 3
GROUP = "clickstream.trending.exact.v1"
WEIGHTS = {"product_view": 1, "add_to_cart": 3, "checkout_started": 4, "checkout_completed": 5}
EVENT_TYPES = WEIGHTS.keys() | {"search_query", "filter_applied", "remove_from_cart", "cart_abandon"}
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def epoch_ms(value):
    if not isinstance(value, datetime):
        raise ValueError("expected a BSON date")
    delta = value.replace(tzinfo=timezone.utc) - EPOCH if value.tzinfo is None else value - EPOCH
    return delta // timedelta(milliseconds=1)


def projection(event):
    payload = json.loads(event["payload_json"])
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    weight = WEIGHTS.get(event["event_type"], 0)
    if not weight:
        return [], 0
    items = payload.get("items") if weight in (4, 5) else [payload]
    if not isinstance(items, list) or not items:
        raise ValueError("missing products")
    products = set()
    for item in items:
        product = item.get("product_id") if isinstance(item, dict) else None
        if not isinstance(product, str) or not product.strip() or len(product) > 128:
            raise ValueError("invalid product_id")
        products.add(product)
    return sorted(products), weight


def validate(event):
    if not re.fullmatch(r"evt_[a-zA-Z0-9_-]{8,64}", event.get("event_id") or ""):
        raise ValueError("invalid event_id")
    if not re.fullmatch(r"1\.[0-9]+", event.get("schema_version") or ""):
        raise ValueError("unsupported schema_version")
    for field in ("session_id", "user_id", "source"):
        value = event.get(field)
        if not isinstance(value, str) or not value.strip() or len(value) > 128:
            raise ValueError(f"invalid {field}")
    if event.get("event_type") not in EVENT_TYPES:
        raise ValueError("unsupported event_type")
    return projection(event)


def envelope(document):
    from bson.json_util import dumps

    fields = ("event_id", "schema_version", "session_id", "user_id", "event_type", "source", "trace_id")
    event = {field: document.get(field) for field in fields}
    event.update(event_timestamp_ms=epoch_ms(document.get("event_timestamp")),
                 ingested_at_ms=epoch_ms(document.get("ingested_at")),
                 payload_json=dumps(document.get("payload")),
                 context_json=dumps(document["context"]) if document.get("context") is not None else None)
    validate(event)
    return event
