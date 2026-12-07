"""Exact BSON-to-JSON serialization preserving Decimal128 precision as decimal strings."""

from datetime import datetime, timezone
import json
from typing import Any
from bson import Decimal128, ObjectId, Timestamp
from .tracing import event_trace


def to_utc_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


def bson_to_json_safe(value: Any, fallback_repr: bool = False) -> Any:
    """Recursively converts BSON types into exact JSON-safe representations without float drift."""
    if isinstance(value, Decimal128):
        return format(value.to_decimal(), 'f')
    if isinstance(value, datetime):
        return to_utc_iso(value)
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, Timestamp):
        return {"t": value.time, "i": value.inc}
    if isinstance(value, dict):
        return {str(k): bson_to_json_safe(v, fallback_repr=fallback_repr) for k, v in value.items()}
    if isinstance(value, list):
        return [bson_to_json_safe(item, fallback_repr=fallback_repr) for item in value]
    if fallback_repr and value is not None and not isinstance(value, (str, int, float, bool)):
        return repr(value)
    return value


def serialize_bronze_record(
    full_document: dict[str, Any],
    cluster_time: Timestamp,
    batch_seq: int,
    consumer_name: str,
) -> str:
    """Serializes one event document plus CDC metadata into a single JSONL line."""
    record = bson_to_json_safe(full_document)
    record["trace_id"] = event_trace(full_document)
    record["_cdc_meta"] = {
        "cluster_time": bson_to_json_safe(cluster_time),
        "batch_seq": batch_seq,
        "consumer": consumer_name,
        "archived_at": to_utc_iso(datetime.now(timezone.utc)),
    }
    return json.dumps(record, ensure_ascii=False, separators=(",", ":"))
