"""Unit tests verifying synthetic simulator outputs conform to Ingestion API contracts."""

import re

from simulator.generator import PUBLIC_SOURCES, SimulatorOptions, generate_events

EVENT_ID_RE = re.compile(r"^evt_[a-zA-Z0-9_-]{8,64}$")


def test_simulator_produces_valid_multi_step_events() -> None:
    events = generate_events(SimulatorOptions(sessions=30, user_pool_size=8, late_ratio=0.1, duplicate_ratio=0.1, seed=7))
    assert len(events) >= 60

    seen_types = set()
    for ev in events:
        assert EVENT_ID_RE.match(ev["event_id"])
        assert ev["schema_version"] == "1.0"
        assert ev["source"] in PUBLIC_SOURCES
        assert ev["event_timestamp"].endswith("Z")
        assert isinstance(ev["payload"], dict)
        seen_types.add(ev["event_type"])

    assert {"search_query", "filter_applied", "product_view", "add_to_cart", "checkout_started", "checkout_completed"}.issubset(seen_types)
    assert "cart_abandon" not in seen_types


def test_offline_fixture_is_byte_reproducible_with_exact_dirty_and_late_counts(tmp_path):
    import hashlib
    import json
    from datetime import datetime

    from simulator.cli import main

    paths = [tmp_path / "first.jsonl", tmp_path / "second.jsonl"]
    for path in paths:
        assert main(["--seed", "72", "--events", "101", "--dirty-rate", "0.17", "--late-rate", "0.29",
                     "--base-time", "2026-12-03T12:00:00Z", "--output", str(path)]) == 0
    encoded = paths[0].read_bytes()
    assert encoded == paths[1].read_bytes()
    manifest = paths[0].with_suffix(".manifest.json").read_bytes()
    assert manifest == paths[1].with_suffix(".manifest.json").read_bytes()
    manifest = json.loads(manifest)
    assert manifest["dataset_sha256"] == hashlib.sha256(encoded).hexdigest()
    rows = [json.loads(line) for line in encoded.splitlines()]
    assert len(rows) == 101
    assert [i for i, row in enumerate(rows) if not row["payload"]] == manifest["dirty_indices"]
    anchor = datetime.fromisoformat(manifest["base_time"])
    assert [i for i, row in enumerate(rows)
            if (anchor - datetime.fromisoformat(row["event_timestamp"])).total_seconds() > 300] == manifest["late_indices"]
    assert len(manifest["dirty_indices"]) == 17
    assert len(manifest["late_indices"]) == 29


def test_offline_late_flags_are_mutually_exclusive():
    import pytest
    from simulator.cli import main

    with pytest.raises(SystemExit) as error:
        main(["--late-ratio", "0.1", "--late-rate", "0.1"])
    assert error.value.code == 2
