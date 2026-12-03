"""Offline DuckDB verification against the Spark time-travel oracle in the same mount."""

from decimal import Decimal
from datetime import datetime, timezone
import json
from pathlib import Path

from analytics.connection import create_duckdb_connection
from analytics.iceberg import load_iceberg, published_tables
from analytics.olap_queries import query_conversion_funnel_summary, query_exact_product_features, query_exact_user_features


def test_spark_and_duckdb_read_identical_published_snapshots():
    lake = Path("/data/lake")
    oracle = json.loads((lake / "oracle.json").read_text())
    with create_duckdb_connection() as conn:
        load_iceberg(conn)
        published = published_tables(lake)
        assert len(oracle) == 3
        assert len({snapshot["snapshot_id"] for snapshot in oracle}) == 3
        assert published["events"].snapshot_id == oracle[-1]["snapshot_id"]
        # Read the older snapshots through the latest immutable metadata file as well.
        for snapshot in oracle:
            ids, count, total, money_type = conn.execute("""
                SELECT list(event_id ORDER BY event_id), count(*),
                       cast(coalesce(sum(total_amount), 0) AS DECIMAL(18,2)), typeof(total_amount)::VARCHAR
                FROM iceberg_scan(?, snapshot_from_id = ?)
                GROUP BY typeof(total_amount)
            """, [str(published["events"].metadata), snapshot["snapshot_id"]]).fetchone()
            assert ids == snapshot["ids"]
            assert count == snapshot["row_count"]
            assert total == Decimal(snapshot["total"])
            assert money_type == "DECIMAL(18,2)"
        assert sum(Decimal(day["total_order_revenue"]) for day in query_conversion_funnel_summary(
            conn, published["conversion_funnel_daily"])) == Decimal("12.34")
        as_of = datetime(2026, 1, 3, 0, 30, tzinfo=timezone.utc)
        assert query_exact_product_features(conn, published["events"], "product", as_of)["view_count_1h"] == 9
        assert query_exact_user_features(conn, published["events"], "user", as_of)["total_views_1h"] == 8
