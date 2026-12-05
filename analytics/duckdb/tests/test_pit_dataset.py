from datetime import datetime, timedelta, timezone

import duckdb

from analytics.pit_dataset import point_in_time


def test_pit_matches_independent_range_join_and_ignores_future_events():
    with duckdb.connect() as conn:
        conn.execute("""CREATE TABLE silver (
            event_id VARCHAR, user_id VARCHAR, product_id VARCHAR, session_id VARCHAR,
            cart_cycle INTEGER, event_type VARCHAR, event_timestamp TIMESTAMPTZ, ingested_at TIMESTAMPTZ
        )""")
        clock = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)
        for eid, user, product, kind, age, delay in [
            ("anchor", "u", "p", "add_to_cart", 0, 0),
            ("view_boundary", "u", "p", "product_view", 3600000, 0),
            ("cart_boundary", "u", "p", "add_to_cart", 86400000, 0),
            ("expired", "u", "p", "product_view", 3600001, 0),
            ("tie1", "u", "p", "product_view", 0, 0),
            ("tie2", "u", "p", "add_to_cart", 0, 0),
            ("search", "u", None, "search_query", 1000, 10),
            ("future", "u", "p", "product_view", -1, 0),
            ("late", "u", "p", "product_view", 1000, 1001),
            ("irrelevant", "v", "q", "product_view", 0, 0),
        ]:
            when = clock - timedelta(milliseconds=age)
            conn.execute("INSERT INTO silver VALUES (?, ?, ?, 'session', NULL, ?, ?, ?)",
                         [eid, user, product, kind, when, when + timedelta(milliseconds=delay)])
        anchors = [{"anchor_event_id": "anchor", "user_id": "u", "product_id": "p", "as_of": clock.isoformat()},
                   {"anchor_event_id": "missing", "user_id": "absent", "product_id": "absent",
                    "as_of": clock.isoformat()}]
        got = point_in_time(conn, conn.table("silver"), anchors).fetchall()
        oracle = conn.execute("""
            SELECT count(*) FILTER (WHERE user_id = 'u' AND event_type = 'product_view'
                                     AND event_timestamp >= ? - INTERVAL 1 HOUR),
                   count(*) FILTER (WHERE user_id = 'u' AND event_type = 'search_query'
                                     AND event_timestamp >= ? - INTERVAL 1 HOUR),
                   count(*) FILTER (WHERE user_id = 'u' AND event_type = 'add_to_cart'
                                     AND event_timestamp >= ? - INTERVAL 24 HOUR),
                   count(*) FILTER (WHERE product_id = 'p' AND event_type = 'product_view'
                                     AND event_timestamp >= ? - INTERVAL 1 HOUR),
                   count(*) FILTER (WHERE product_id = 'p' AND event_type = 'add_to_cart'
                                     AND event_timestamp >= ? - INTERVAL 1 HOUR)
            FROM silver WHERE event_id <> 'anchor' AND event_timestamp <= ? AND ingested_at <= ?
        """, [clock] * 7).fetchone()
        assert got[0][-8:-3] == oracle == (2, 1, 2, 2, 1)
        assert got[0][-3:] == (0.5, False, False)
        assert got[1][-8:] == (0, 0, 0, 0, 0, 0, True, True)
        conn.execute("INSERT INTO silver VALUES ('more_future','u','p','s',NULL,'add_to_cart',?,?)",
                     [clock, clock + timedelta(milliseconds=1)])
        assert point_in_time(conn, conn.table("silver"), anchors).fetchall() == got


def test_training_labels_respect_availability_and_cycle():
    with duckdb.connect() as conn:
        clock = datetime(2026, 12, 1, tzinfo=timezone.utc)
        conn.execute("""CREATE TABLE silver (
            event_id VARCHAR, user_id VARCHAR, product_id VARCHAR, session_id VARCHAR,
            cart_cycle INTEGER, event_type VARCHAR, event_timestamp TIMESTAMPTZ, ingested_at TIMESTAMPTZ,
            items_json VARCHAR)""")
        for eid, session, kind, hour, delay in [
            ("a", "a", "add_to_cart", 0, 0), ("abandon", "a", "cart_abandon", 1, 0),
            ("complete", "a", "checkout_completed", 2, 0), ("next", "a", "add_to_cart", 3, 0),
            ("next_abandon", "a", "cart_abandon", 4, 0), ("b", "b", "add_to_cart", 0, 0),
            ("c", "c", "checkout_started", 0, 0), ("c_abandon", "c", "cart_abandon", 1, 0),
            ("late_close", "b", "checkout_completed", 1, 60),
        ]:
            when = clock + timedelta(hours=hour)
            conn.execute("INSERT INTO silver VALUES (?, 'u', ?, ?, NULL, ?, ?, ?, ?)", [
                eid, None if kind == "checkout_started" else "p", session, kind, when,
                when + timedelta(hours=delay), '[{"product_id":"p"}]' if kind == "checkout_started" else None,
            ])
        anchors = [{"anchor_event_id": eid, "user_id": "u", "product_id": "p",
                    "as_of": (clock + timedelta(hours=3 if eid == "next" else 0)).isoformat()}
                   for eid in ("a", "next", "b", "c")]
        early = point_in_time(conn, conn.table("silver"), anchors, (clock + timedelta(hours=5)).isoformat()).fetchall()
        mature = point_in_time(conn, conn.table("silver"), anchors, (clock + timedelta(hours=48)).isoformat()).fetchall()
        assert [row[5] for row in early] == [0, None, None, None]
        assert [row[5] for row in mature] == [0, 1, None, 1]
        assert mature[1][4].endswith("+00")
        assert mature[3][-8:] == early[3][-8:]


def test_pit_drops_empty_intervals_and_rejects_invalid_anchors(tmp_path):
    from pathlib import Path
    import pytest
    from analytics.pit_dataset import write_dataset

    with duckdb.connect() as conn:
        clock = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)
        conn.execute("""CREATE TABLE silver (
            event_id VARCHAR, user_id VARCHAR, product_id VARCHAR, session_id VARCHAR,
            cart_cycle INTEGER, event_type VARCHAR, event_timestamp TIMESTAMPTZ, ingested_at TIMESTAMPTZ
        )""")
        # Event ingested > 1h after event_timestamp: start_ms >= end_ms for 1h windows -> empty interval, must not leak or go negative.
        conn.execute(
            "INSERT INTO silver VALUES ('very_late', 'u', 'p', 's', NULL, 'product_view', ?, ?)",
            [clock - timedelta(hours=2), clock - timedelta(minutes=1)],
        )
        # Same-timestamp tie-break: add_to_cart (priority 2) and checkout_completed (priority 5) at exact same ms.
        conn.execute(
            "INSERT INTO silver VALUES ('tie_atc', 'u2', 'p2', 's_tie', NULL, 'add_to_cart', ?, ?)",
            [clock, clock],
        )
        conn.execute(
            "INSERT INTO silver VALUES ('tie_done', 'u2', 'p2', 's_tie', NULL, 'checkout_completed', ?, ?)",
            [clock, clock],
        )
        anchors = [{"anchor_event_id": "a1", "user_id": "u", "product_id": "p", "as_of": clock.isoformat()}]
        row = point_in_time(conn, conn.table("silver"), anchors).fetchone()
        assert row[-8:] == (0, 0, 0, 0, 0, 0.0, True, True)

        tie_anchor = [{"anchor_event_id": "tie_atc", "user_id": "u2", "product_id": "p2", "as_of": clock.isoformat()}]
        tie_label = point_in_time(
            conn, conn.table("silver"), tie_anchor, (clock + timedelta(hours=25)).isoformat()
        ).fetchone()
        assert tie_label[5] == 0

        # Naive timestamp or label_available_at < as_of must fail closed.
        with pytest.raises(ValueError, match="timezone"):
            point_in_time(conn, conn.table("silver"), [
                {"anchor_event_id": "a1", "user_id": "u", "product_id": "p", "as_of": "2026-12-03T12:00:00"}
            ])
        with pytest.raises(ValueError, match="before its anchor"):
            point_in_time(conn, conn.table("silver"), [
                {"anchor_event_id": "a1", "user_id": "u", "product_id": "p", "as_of": clock.isoformat(),
                 "label": 1, "label_available_at": (clock - timedelta(seconds=1)).isoformat()}
            ])
        with pytest.raises(ValueError, match="Invalid PIT snapshot"):
            write_dataset(conn, tmp_path, 0, tmp_path / "a.jsonl", tmp_path / "out.jsonl")
        same = tmp_path / "same.jsonl"
        with pytest.raises(ValueError, match="Invalid PIT snapshot"):
            write_dataset(conn, tmp_path, 1, same, same)
