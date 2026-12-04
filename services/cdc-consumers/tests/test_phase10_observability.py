from datetime import datetime, timedelta, timezone
import json
from unittest.mock import Mock

from bson import Timestamp

from cdc.metrics import samples
from cdc.serialization import serialize_bronze_record
from cdc.tracing import event_trace


def test_legacy_and_current_bronze_traces_share_the_same_normalizer():
    legacy = {"event_id": "evt_legacy_00", "payload": {"keyword": "original"}}
    supplied = {**legacy, "trace_id": "0123456789abcdef0123456789ABCDEF"}
    for doc in (legacy, supplied):
        trace = event_trace(doc)
        record = json.loads(serialize_bronze_record(doc, Timestamp(1, 1), 1, "cold"))
        assert record["trace_id"] == trace
        assert record["payload"] == legacy["payload"]
        assert len(trace) == 32
    assert "trace_id" not in legacy


def test_invalid_legacy_trace_is_stable_and_excludes_payload_pii():
    first = {"event_id": "evt_legacy_01", "trace_id": "malformed", "payload": {"email": "one@example.test"}}
    second = {**first, "payload": {"email": "two@example.test"}}
    assert event_trace(first) == event_trace(second)
    assert event_trace(first) != event_trace({**first, "event_id": "evt_legacy_02"})
    assert "one@example.test" not in event_trace(first)


def test_exporter_uses_verified_bronze_denominator_and_redis_oom(tmp_path):
    redis = Mock()
    redis.info.return_value = {
        "used_memory": 82, "maxmemory": 100, "maxmemory_policy": "noeviction", "evicted_keys": 0,
        "errorstat_OOM": {"count": 2},
    }
    redis.get.return_value = "234"
    watermark = Mock()
    now = datetime.now(timezone.utc)
    watermark.find_one.return_value = {"archived_at": now, "min_ingested_at": now - timedelta(seconds=2)}
    path = tmp_path / "report.json"
    path.write_text('{"verified_bronze_rows":4,"verified_quarantined_rows":1,"raw_rows":9}')
    output = samples({"bronze_archive_watermarks": watermark}, redis, path, "bench:")
    assert "clickstream_dq_quarantine_rate 0.25" in output
    assert "clickstream_cdc_hot_lag_seconds 0.234" in output
    assert "clickstream_cdc_cold_lag_seconds 2.0" in output
    assert "clickstream_redis_oom_errors_total 2" in output
    assert "user_id" not in output
