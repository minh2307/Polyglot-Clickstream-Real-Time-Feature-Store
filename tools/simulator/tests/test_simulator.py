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
