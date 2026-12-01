"""Phase 5 tests for DuckDB OLAP queries and Online/Offline Feature Parity verification."""

from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from analytics.connection import create_duckdb_connection
from analytics.feature_parity import verify_feature_parity
from analytics.olap_queries import (
    query_conversion_funnel_summary,
    query_exact_product_features,
    query_exact_user_features,
    query_search_no_result_rate,
    query_top_trending_products,
    query_user_behavior_summary,
)


def _seed_parquet_lake(lake_dir: Path) -> None:
    silver_dir = lake_dir / "silver" / "events" / "event_date=2026-12-01"
    funnel_dir = lake_dir / "gold" / "conversion_funnel_daily" / "event_date=2026-12-01"
    silver_dir.mkdir(parents=True, exist_ok=True)
    funnel_dir.mkdir(parents=True, exist_ok=True)

    conn = create_duckdb_connection(memory_limit="256MB", threads=2)
    try:
        conn.execute(
            """
            CREATE TABLE silver_seed (
                event_id VARCHAR,
                event_type VARCHAR,
                user_id VARCHAR,
                session_id VARCHAR,
                event_timestamp TIMESTAMPTZ,
                product_id VARCHAR,
                total_amount DECIMAL(18, 2),
                search_keyword VARCHAR,
                result_count INTEGER,
                items_json VARCHAR
            );
            """
        )
        items_dup = json.dumps(
            [
                {"product_id": "prod_x", "quantity": "1", "unit_price": "18500000.75"},
                {"product_id": "prod_x", "quantity": "1", "unit_price": "0.25"},
            ]
        )
        conn.executemany(
            "INSERT INTO silver_seed VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("e1", "product_view", "u1", "s1", "2026-12-01T11:00:00Z", "prod_x", None, None, None, None),
                ("e2", "add_to_cart", "u1", "s1", "2026-12-01T11:10:00Z", "prod_x", None, None, None, None),
                ("e3", "checkout_started", "u1", "s1", "2026-12-01T11:15:00Z", None, None, None, None, items_dup),
                ("e4", "checkout_completed", "u1", "s1", "2026-12-01T11:20:00Z", None, Decimal("18500001.00"), None, None, items_dup),
                ("e5", "search_query", "u1", "s1", "2026-12-01T11:25:00Z", None, None, "rare item", 0, None),
                ("e6", "search_query", "u2", "s2", "2026-12-01T11:30:00Z", None, None, "laptop", 12, None),
                # Outside 1h / after as_of=12:00:00Z -> must be excluded from 12:00Z 1h parity
                ("e7", "product_view", "u1", "s1", "2026-12-01T10:59:59Z", "prod_x", None, None, None, None),
                ("e8", "product_view", "u1", "s1", "2026-12-01T12:00:01Z", "prod_x", None, None, None, None),
            ],
        )
        conn.execute(f"COPY silver_seed TO '{silver_dir / 'part-0.parquet'}' (FORMAT PARQUET);")

        conn.execute(
            """
            CREATE TABLE funnel_seed (
                session_id VARCHAR,
                cart_cycle INTEGER,
                reached_view BOOLEAN,
                reached_add_to_cart BOOLEAN,
                reached_checkout_started BOOLEAN,
                reached_checkout_completed BOOLEAN,
                is_abandoned BOOLEAN,
                order_revenue DECIMAL(18, 2),
                abandoned_cart_value DECIMAL(18, 2)
            );
            """
        )
        conn.executemany(
            "INSERT INTO funnel_seed VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("s1", 1, True, True, True, True, False, Decimal("18500001.00"), None),
                ("s2", 1, True, True, False, False, True, Decimal("0.00"), Decimal("99.50")),
            ],
        )
        conn.execute(f"COPY funnel_seed TO '{funnel_dir / 'part-0.parquet'}' (FORMAT PARQUET);")
    finally:
        conn.close()


def _mock_http_response(payload: dict) -> MagicMock:
    resp = MagicMock()
    resp.json.return_value = payload
    resp.raise_for_status.return_value = None
    return resp


def test_duckdb_olap_queries_preserve_decimal_precision_and_metrics(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed_parquet_lake(lake)

    as_of = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    conn = create_duckdb_connection(memory_limit="256MB", threads=2)
    try:
        trending = query_top_trending_products(conn, lake / "silver" / "events", as_of, limit=5)
        assert len(trending) == 1
        assert trending[0]["product_id"] == "prod_x"
        # 1.0 (e1) + 3.0 (e2) + 4.0 (e3 deduped per event) + 5.0 (e4 deduped per event) = 13.0
        assert trending[0]["score"] == pytest.approx(13.0, abs=1e-6)

        funnel = query_conversion_funnel_summary(conn, lake / "gold" / "conversion_funnel_daily")
        assert len(funnel) == 1
        assert funnel[0]["completed_cycles"] == 1
        assert funnel[0]["abandoned_cycles"] == 1
        assert funnel[0]["total_order_revenue"] == "18500001.00"
        assert funnel[0]["total_abandoned_value"] == "99.50"

        search = query_search_no_result_rate(conn, lake / "silver" / "events")
        assert search["total_searches"] == 2
        assert search["zero_result_searches"] == 1
        assert search["no_result_rate"] == 0.5
        assert search["top_zero_result_keywords"][0]["keyword"] == "rare item"

        users = query_user_behavior_summary(conn, lake / "silver" / "events")
        assert users[0]["user_id"] == "u1"
        assert users[0]["total_spend"] == "18500001.00"
    finally:
        conn.close()


def test_feature_parity_zero_discrepancy_and_drift_detection(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _seed_parquet_lake(lake)
    as_of = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    conn = create_duckdb_connection(memory_limit="256MB", threads=2)

    try:
        exact_user = query_exact_user_features(conn, lake / "silver" / "events", "u1", as_of)
        exact_prod = query_exact_product_features(conn, lake / "silver" / "events", "prod_x", as_of)
        assert exact_user == {"user_id": "u1", "total_views_1h": 1, "search_count_1h": 1, "cart_add_count_24h": 1}
        assert exact_prod == {"product_id": "prod_x", "view_count_1h": 1, "cart_count_1h": 1, "view_to_cart_rate_1h": 1.0}

        session_ok = MagicMock()
        session_ok.get.side_effect = [
            _mock_http_response({"features": exact_user}),
            _mock_http_response({"features": exact_prod}),
            _mock_http_response({"granularity": "5m_bucket_13_approx", "items": [{"product_id": "prod_x", "score": 13.0}]}),
        ]
        ok_report = verify_feature_parity(
            conn=conn,
            silver_events_dir=lake / "silver" / "events",
            api_base_url="http://api:8080",
            user_ids=["u1"],
            product_ids=["prod_x"],
            as_of_dt=as_of,
            http_session=session_ok,
        )
        assert ok_report["exact_parity_passed"] is True
        assert ok_report["exact_discrepancy_count"] == 0

        # Simulate online/offline drift on user total_views_1h
        session_drift = MagicMock()
        drifted_user = dict(exact_user, total_views_1h=99)
        session_drift.get.side_effect = [
            _mock_http_response({"features": drifted_user}),
            _mock_http_response({"features": exact_prod}),
            _mock_http_response({"granularity": "5m_bucket_13_approx", "items": [{"product_id": "prod_x", "score": 13.0}]}),
        ]
        fail_report = verify_feature_parity(
            conn=conn,
            silver_events_dir=lake / "silver" / "events",
            api_base_url="http://api:8080",
            user_ids=["u1"],
            product_ids=["prod_x"],
            as_of_dt=as_of,
            http_session=session_drift,
        )
        assert fail_report["exact_parity_passed"] is False
        assert fail_report["exact_discrepancy_count"] == 1
        assert fail_report["mismatches"][0]["diffs"]["total_views_1h"] == {"online": 99, "offline": 1}
    finally:
        conn.close()


def test_empty_lake_returns_clean_results(tmp_path: Path) -> None:
    empty = tmp_path / "empty_lake"
    as_of = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    conn = create_duckdb_connection(memory_limit="128MB", threads=1)
    try:
        assert query_top_trending_products(conn, empty / "silver" / "events", as_of) == []
        assert query_conversion_funnel_summary(conn, empty / "gold" / "conversion_funnel_daily") == []
        assert query_search_no_result_rate(conn, empty / "silver" / "events")["total_searches"] == 0
        assert query_user_behavior_summary(conn, empty / "silver" / "events") == []
    finally:
        conn.close()
