"""Analytical DuckDB SQL queries over Silver and Gold Parquet datasets."""

from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

import duckdb

from .iceberg import IcebergSnapshot, LakeSource

ONE_HOUR_MS = 3_600_000
TWENTY_FOUR_HOURS_MS = 86_400_000


def _data_path(base_dir: LakeSource) -> str | None:
    if isinstance(base_dir, IcebergSnapshot):
        return str(base_dir.metadata)
    if not base_dir.exists():
        return None
    if not any(base_dir.rglob("*.parquet")):
        return None
    return str(base_dir / "*" / "*.parquet")


def _query(conn, source, sql, params):
    if isinstance(source, IcebergSnapshot):
        sql = sql.replace("read_parquet(?, hive_partitioning=true)",
                          f"iceberg_scan(?, snapshot_from_id = {int(source.snapshot_id)})")
    return conn.execute(sql, params)


def _to_epoch_ms(dt: datetime) -> int:
    utc_dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return int(utc_dt.timestamp() * 1000)


def query_top_trending_products(
    conn: duckdb.DuckDBPyConnection,
    silver_events_dir: LakeSource,
    as_of_dt: datetime,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """Computes exact 1h weighted trending product leaderboard over Silver Parquet."""
    glob_path = _data_path(silver_events_dir)
    if glob_path is None:
        return []
    as_of_ms = _to_epoch_ms(as_of_dt)
    min_ms = as_of_ms - ONE_HOUR_MS

    sql = """
    WITH direct_events AS (
        SELECT
            event_id,
            product_id,
            CASE
                WHEN event_type = 'product_view' THEN 1.0
                WHEN event_type = 'add_to_cart' THEN 3.0
                ELSE 0.0
            END AS weight
        FROM read_parquet(?, hive_partitioning=true)
        WHERE event_type IN ('product_view', 'add_to_cart')
          AND product_id IS NOT NULL
          AND epoch_ms(event_timestamp) BETWEEN ? AND ?
    ),
    exploded_checkout AS (
        SELECT DISTINCT
            event_id,
            item_obj.product_id AS product_id,
            CASE
                WHEN event_type = 'checkout_started' THEN 4.0
                WHEN event_type = 'checkout_completed' THEN 5.0
                ELSE 0.0
            END AS weight
        FROM (
            SELECT
                event_id,
                event_type,
                UNNEST(from_json(items_json, '[{"product_id":"VARCHAR"}]')) AS item_obj
            FROM read_parquet(?, hive_partitioning=true)
            WHERE event_type IN ('checkout_started', 'checkout_completed')
              AND items_json IS NOT NULL
              AND epoch_ms(event_timestamp) BETWEEN ? AND ?
        ) sub
        WHERE item_obj.product_id IS NOT NULL AND item_obj.product_id <> ''
    ),
    combined AS (
        SELECT product_id, weight FROM direct_events
        UNION ALL
        SELECT product_id, weight FROM exploded_checkout
    )
    SELECT
        product_id,
        ROUND(SUM(weight), 4) AS exact_score
    FROM combined
    GROUP BY product_id
    ORDER BY exact_score DESC, product_id ASC
    LIMIT ?
    """
    rows = _query(conn, silver_events_dir, sql, [glob_path, min_ms, as_of_ms, glob_path, min_ms, as_of_ms, limit]).fetchall()
    return [
        {"rank": idx + 1, "product_id": r[0], "score": float(r[1])}
        for idx, r in enumerate(rows)
    ]


def query_conversion_funnel_summary(
    conn: duckdb.DuckDBPyConnection,
    gold_funnel_dir: LakeSource,
) -> list[dict[str, Any]]:
    """Aggregates daily conversion funnel metrics and exact DECIMAL(18,2) revenue from Gold Parquet."""
    glob_path = _data_path(gold_funnel_dir)
    if glob_path is None:
        return []

    sql = """
    SELECT
        CAST(event_date AS VARCHAR) AS event_date,
        COUNT(*) AS total_cycles,
        SUM(CASE WHEN reached_view THEN 1 ELSE 0 END) AS viewed_cycles,
        SUM(CASE WHEN reached_add_to_cart THEN 1 ELSE 0 END) AS added_to_cart_cycles,
        SUM(CASE WHEN reached_checkout_started THEN 1 ELSE 0 END) AS checkout_started_cycles,
        SUM(CASE WHEN reached_checkout_completed THEN 1 ELSE 0 END) AS completed_cycles,
        SUM(CASE WHEN is_abandoned THEN 1 ELSE 0 END) AS abandoned_cycles,
        CAST(COALESCE(SUM(order_revenue), 0) AS DECIMAL(18, 2)) AS total_order_revenue,
        CAST(COALESCE(SUM(abandoned_cart_value), 0) AS DECIMAL(18, 2)) AS total_abandoned_value
    FROM read_parquet(?, hive_partitioning=true)
    GROUP BY event_date
    ORDER BY event_date ASC
    """
    rows = _query(conn, gold_funnel_dir, sql, [glob_path]).fetchall()
    results: list[dict[str, Any]] = []
    for r in rows:
        total_cycles = int(r[1])
        completed = int(r[5])
        abandoned = int(r[6])
        added = int(r[3])
        results.append(
            {
                "event_date": r[0],
                "total_cycles": total_cycles,
                "viewed_cycles": int(r[2]),
                "added_to_cart_cycles": added,
                "checkout_started_cycles": int(r[4]),
                "completed_cycles": completed,
                "abandoned_cycles": abandoned,
                "cart_to_purchase_rate": round(completed / added, 4) if added > 0 else 0.0,
                "cart_abandonment_rate": round(abandoned / added, 4) if added > 0 else 0.0,
                "total_order_revenue": str(Decimal(r[7]).quantize(Decimal("0.01"))),
                "total_abandoned_value": str(Decimal(r[8]).quantize(Decimal("0.01"))),
            }
        )
    return results


def query_search_no_result_rate(
    conn: duckdb.DuckDBPyConnection,
    silver_events_dir: LakeSource,
    limit: int = 20,
) -> dict[str, Any]:
    """Calculates overall and per-keyword zero-result search rates over Silver Parquet."""
    glob_path = _data_path(silver_events_dir)
    if glob_path is None:
        return {"total_searches": 0, "zero_result_searches": 0, "no_result_rate": 0.0, "top_zero_result_keywords": []}

    overall_sql = """
    SELECT
        COUNT(*) AS total_searches,
        SUM(CASE WHEN COALESCE(result_count, 0) = 0 THEN 1 ELSE 0 END) AS zero_result_searches
    FROM read_parquet(?, hive_partitioning=true)
    WHERE event_type = 'search_query'
    """
    total, zero = _query(conn, silver_events_dir, overall_sql, [glob_path]).fetchone()
    total_int = int(total or 0)
    zero_int = int(zero or 0)

    top_sql = """
    SELECT
        COALESCE(search_keyword, '') AS keyword,
        COUNT(*) AS searches,
        SUM(CASE WHEN COALESCE(result_count, 0) = 0 THEN 1 ELSE 0 END) AS zero_results
    FROM read_parquet(?, hive_partitioning=true)
    WHERE event_type = 'search_query' AND search_keyword IS NOT NULL
    GROUP BY search_keyword
    HAVING SUM(CASE WHEN COALESCE(result_count, 0) = 0 THEN 1 ELSE 0 END) > 0
    ORDER BY zero_results DESC, searches DESC, keyword ASC
    LIMIT ?
    """
    top_rows = _query(conn, silver_events_dir, top_sql, [glob_path, limit]).fetchall()
    return {
        "total_searches": total_int,
        "zero_result_searches": zero_int,
        "no_result_rate": round(zero_int / total_int, 4) if total_int > 0 else 0.0,
        "top_zero_result_keywords": [
            {
                "keyword": r[0],
                "searches": int(r[1]),
                "zero_results": int(r[2]),
                "no_result_rate": round(int(r[2]) / int(r[1]), 4) if int(r[1]) > 0 else 0.0,
            }
            for r in top_rows
        ],
    }


def query_user_behavior_summary(
    conn: duckdb.DuckDBPyConnection,
    silver_events_dir: LakeSource,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Summarizes per-user engagement metrics and exact DECIMAL(18,2) spend from Silver Parquet."""
    glob_path = _data_path(silver_events_dir)
    if glob_path is None:
        return []

    sql = """
    SELECT
        user_id,
        COUNT(*) AS total_events,
        SUM(CASE WHEN event_type = 'product_view' THEN 1 ELSE 0 END) AS total_views,
        SUM(CASE WHEN event_type = 'search_query' THEN 1 ELSE 0 END) AS total_searches,
        SUM(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS total_cart_adds,
        SUM(CASE WHEN event_type = 'checkout_completed' THEN 1 ELSE 0 END) AS completed_orders,
        CAST(COALESCE(SUM(CASE WHEN event_type = 'checkout_completed' THEN total_amount ELSE 0 END), 0) AS DECIMAL(18, 2)) AS total_spend
    FROM read_parquet(?, hive_partitioning=true)
    GROUP BY user_id
    ORDER BY total_spend DESC, total_events DESC, user_id ASC
    LIMIT ?
    """
    rows = _query(conn, silver_events_dir, sql, [glob_path, limit]).fetchall()
    return [
        {
            "user_id": r[0],
            "total_events": int(r[1]),
            "total_views": int(r[2]),
            "total_searches": int(r[3]),
            "total_cart_adds": int(r[4]),
            "completed_orders": int(r[5]),
            "total_spend": str(Decimal(r[6]).quantize(Decimal("0.01"))),
        }
        for r in rows
    ]


def query_exact_user_features(
    conn: duckdb.DuckDBPyConnection,
    silver_events_dir: LakeSource,
    user_id: str,
    as_of_dt: datetime,
) -> dict[str, Any]:
    """Computes exact rolling-window offline user features matching Redis Online Feature semantics."""
    glob_path = _data_path(silver_events_dir)
    if glob_path is None:
        return {"user_id": user_id, "total_views_1h": 0, "search_count_1h": 0, "cart_add_count_24h": 0}

    as_of_ms = _to_epoch_ms(as_of_dt)
    cutoff_1h = as_of_ms - ONE_HOUR_MS
    cutoff_24h = as_of_ms - TWENTY_FOUR_HOURS_MS

    sql = """
    SELECT
        COALESCE(SUM(CASE WHEN event_type = 'product_view' AND epoch_ms(event_timestamp) BETWEEN ? AND ? THEN 1 ELSE 0 END), 0) AS total_views_1h,
        COALESCE(SUM(CASE WHEN event_type = 'search_query' AND epoch_ms(event_timestamp) BETWEEN ? AND ? THEN 1 ELSE 0 END), 0) AS search_count_1h,
        COALESCE(SUM(CASE WHEN event_type = 'add_to_cart' AND epoch_ms(event_timestamp) BETWEEN ? AND ? THEN 1 ELSE 0 END), 0) AS cart_add_count_24h
    FROM read_parquet(?, hive_partitioning=true)
    WHERE user_id = ?
      AND epoch_ms(event_timestamp) BETWEEN ? AND ?
    """
    row = _query(
        conn, silver_events_dir, sql,
        [cutoff_1h, as_of_ms, cutoff_1h, as_of_ms, cutoff_24h, as_of_ms, glob_path, user_id, cutoff_24h, as_of_ms],
    ).fetchone()
    return {
        "user_id": user_id,
        "total_views_1h": int(row[0] or 0),
        "search_count_1h": int(row[1] or 0),
        "cart_add_count_24h": int(row[2] or 0),
    }


def query_exact_product_features(
    conn: duckdb.DuckDBPyConnection,
    silver_events_dir: LakeSource,
    product_id: str,
    as_of_dt: datetime,
) -> dict[str, Any]:
    """Computes exact rolling-window offline product features matching Redis Online Feature semantics."""
    glob_path = _data_path(silver_events_dir)
    if glob_path is None:
        return {"product_id": product_id, "view_count_1h": 0, "cart_count_1h": 0, "view_to_cart_rate_1h": 0.0}

    as_of_ms = _to_epoch_ms(as_of_dt)
    cutoff_1h = as_of_ms - ONE_HOUR_MS

    sql = """
    SELECT
        COALESCE(SUM(CASE WHEN event_type = 'product_view' THEN 1 ELSE 0 END), 0) AS view_count_1h,
        COALESCE(SUM(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END), 0) AS cart_count_1h
    FROM read_parquet(?, hive_partitioning=true)
    WHERE product_id = ?
      AND event_type IN ('product_view', 'add_to_cart')
      AND epoch_ms(event_timestamp) BETWEEN ? AND ?
    """
    row = _query(conn, silver_events_dir, sql, [glob_path, product_id, cutoff_1h, as_of_ms]).fetchone()
    views = int(row[0] or 0)
    carts = int(row[1] or 0)
    rate = (
        float((Decimal(carts) / Decimal(views)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))
        if views > 0
        else 0.0
    )
    return {
        "product_id": product_id,
        "view_count_1h": views,
        "cart_count_1h": carts,
        "view_to_cart_rate_1h": rate,
    }
