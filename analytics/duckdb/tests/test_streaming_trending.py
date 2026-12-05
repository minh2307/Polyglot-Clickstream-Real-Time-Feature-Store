from datetime import datetime, timedelta, timezone

import duckdb

from analytics.streaming_trending import reconcile


def test_finalized_parity_checks_full_catalog_and_reports_silver_drift():
    cutoff = datetime(2026, 1, 1, 2, tzinfo=timezone.utc)
    with duckdb.connect() as conn:
        conn.execute("""CREATE TABLE silver(event_id VARCHAR, event_timestamp TIMESTAMPTZ,
                                            event_type VARCHAR, product_id VARCHAR, items_json VARCHAR)""")
        conn.executemany("INSERT INTO silver VALUES (?, ?, ?, ?, ?)", [
            ("lower", cutoff - timedelta(hours=1), "product_view", "p1", None),
            ("outside", cutoff - timedelta(hours=1, milliseconds=1), "product_view", "p1", None),
            ("upper", cutoff, "checkout_completed",
             None, '[{"product_id":"p1"},{"product_id":"p1"},{"product_id":"p2"}]'),
            ("upper", cutoff, "checkout_completed",
             None, '[{"product_id":"p1"},{"product_id":"p1"},{"product_id":"p2"}]'),
            ("late", cutoff, "add_to_cart", "p3", None),
            ("future", cutoff + timedelta(milliseconds=1), "add_to_cart", "p2", None),
        ])
        online = {"p1": 6, "p2": 5}
        report = reconcile(conn, conn.table("silver"), cutoff, ["p1", "p2", "p3", "p4"], online,
                           {"late": "post_watermark", "outside": "out_of_bounds"})
        assert report["trending_mae"] == report["trending_max_abs_delta"] == 0
        assert report["trending_full_silver_mae"] == .75
        assert report["trending_full_silver_max_abs_delta"] == 3
        assert report["late_beyond_watermark"] == report["out_of_bounds"] == 1
        assert [row["product_id"] for row in report["trending_deltas"]] == ["p1", "p2", "p3", "p4"]
        mismatched = reconcile(conn, conn.table("silver"), cutoff, [], {}, {"late": "post_watermark"})
        assert mismatched["trending_max_abs_delta"] == 6


def test_empty_silver_and_catalog_have_zero_drift():
    with duckdb.connect() as conn:
        conn.execute("""CREATE TABLE silver(event_id VARCHAR, event_timestamp TIMESTAMPTZ,
                                            event_type VARCHAR, product_id VARCHAR, items_json VARCHAR)""")
        report = reconcile(conn, conn.table("silver"), datetime(2026, 1, 1, tzinfo=timezone.utc), [], {}, {})
        assert report["trending_mae"] == report["trending_full_silver_mae"] == 0
