from datetime import datetime, timezone
from decimal import Decimal

import pytest

from etl.contract import Contract, parse_record


AS_OF = datetime(2026, 1, 3, tzinfo=timezone.utc)


def view(**overrides):
    return {
        "event_id": "evt_12345678", "user_id": "user", "session_id": "session",
        "event_type": "product_view", "source": "simulator", "schema_version": "1.0",
        "event_timestamp": "2026-01-02T23:55:00Z", "ingested_at": "2026-01-03T00:00:00Z",
        "payload": {"product_id": "product", "category": "category", "price": "12.34", "currency": "USD"},
        **overrides,
    }


@pytest.mark.parametrize(("patch", "reason"), [
    ({"event_id": "evt_short"}, "INVALID_EVENT_ID"),
    ({"user_id": 123}, "INVALID_IDENTITY"),
    ({"schema_version": "2.0"}, "INVALID_SCHEMA_VERSION"),
    ({"event_timestamp": "1969-12-31T23:59:59.999Z"}, "INVALID_TIMESTAMP"),
    ({"event_timestamp": "2026-01-03T00:05:00.000001Z"}, "INVALID_TIMESTAMP"),
    ({"event_timestamp": "2026-01-02T23:55:00+00:99"}, "INVALID_TIMESTAMP"),
    ({"ingested_at": "2026-01-03T00:05:01Z"}, "INVALID_TIMESTAMP"),
    ({"payload": {"product_id": "p", "category": "category", "price": "-0.001"}}, "INVALID_MONEY"),
    ({"payload": {"product_id": "p", "category": "category", "price": "1.001"}}, "INVALID_MONEY"),
    ({"payload": {"product_id": "p", "category": "category", "price": "10000000000000000.00"}}, "INVALID_MONEY"),
])
def test_invalid_contract_records(patch, reason):
    assert Contract.load("1.0").validate(view(**patch), AS_OF).reason == reason


def test_inclusive_timestamp_money_and_null_gate_boundaries():
    contract = Contract.load("1.0")
    record = view(event_timestamp="2026-01-03T00:05:00Z")
    record["payload"]["price"] = Decimal("9999999999999999.990")
    assert contract.validate(record, AS_OF).document["payload"]["price"] == "9999999999999999.99"
    assert contract.failed_null_fields({"event_id": 1}, 21) == []
    assert contract.failed_null_fields({"event_id": 1}, 20) == []
    assert contract.failed_null_fields({"event_id": 1}, 19) == ["event_id"]


def test_repair_only_explicit_timezone_and_unambiguous_money():
    contract = Contract.load("1.0")
    record = view(event_timestamp="2026-01-02 18:55:00-0500")
    record["payload"]["price"] = "1.234,56"
    assert contract.validate(record, AS_OF).reason
    fixed = contract.validate(record, AS_OF, repair=True)
    assert fixed.document["event_timestamp"] == "2026-01-02T23:55:00.000000000Z"
    assert fixed.document["payload"]["price"] == "1234.56"
    assert fixed.document["payload"]["currency"] == "USD"
    assert contract.validate(view(event_timestamp="2026-01-02T23:55:00"), AS_OF, repair=True).reason
    record["payload"]["price"] = "1,234"
    assert contract.validate(record, AS_OF, repair=True).reason


def test_raw_json_preserves_decimals_and_rejects_duplicate_keys():
    assert parse_record(b'{"amount":9999999999999999.99}')["amount"] == Decimal("9999999999999999.99")
    assert parse_record(b'{"id":1,"id":2}') is None
    assert parse_record(b'{"n":NaN}') is None


@pytest.mark.parametrize(('value', 'expected'), [
    ('1.85E+7', '18500000.00'), ('1e-2', '0.01'),
    ('9.99999999999999999E15', '9999999999999999.99'),
    ('1e-3', None), ('1e16', None), ('-1e2', None), ('NaN', None), ('Infinity', None),
])
def test_versioned_scientific_money_repair_is_exact(value, expected):
    record = view()
    record['payload']['price'] = value
    assert Contract.load('1.0').validate(record, AS_OF, repair=True).reason == 'INVALID_MONEY'
    contract = Contract.load('1.1')
    assert contract.validate(record, AS_OF).reason == 'INVALID_MONEY'
    fixed = contract.validate(record, AS_OF, repair=True)
    if expected is None:
        assert fixed.reason == 'INVALID_MONEY'
    else:
        assert fixed.document['payload']['price'] == expected


def test_filter_payload_uses_the_api_json_object_contract():
    contract = Contract.load("1.0")
    payload = {"filters": {"in_stock": True, "categories": ["audio", "desk"], "price": {"max": 50}}}
    doc = view(event_type="filter_applied", payload=payload)
    assert contract.validate(doc, AS_OF).document["payload"] == payload
    doc["payload"] = {"filters": {str(i): True for i in range(21)}}
    assert contract.validate(doc, AS_OF).reason == "INVALID_PAYLOAD"
def test_staging_keeps_validated_doc_typed_and_decimal_hash_unchanged():
    from decimal import Decimal
    from io import StringIO
    import json
    from etl.lake_input import content_digest, stage_record
    document = {"event_id": "evt_staged", "ingested_at": "2026-01-01T00:00:00Z",
                "payload": {"price": Decimal("9999999999999999.99"), "filters": {"z": "last", "a": "first"}}}
    stream = StringIO()
    digest = stage_record(stream, document, "bronze/source.jsonl", 0, "a" * 64, "2026-01-01")
    staged = json.loads(stream.getvalue())
    assert staged["doc"]["payload"]["price"] == "9999999999999999.99"
    assert list(staged["doc"]["payload"]["filters"]) == ["a", "z"]
    assert "raw_json" not in staged
    assert digest == staged["_content_sha256"] == content_digest(document)
