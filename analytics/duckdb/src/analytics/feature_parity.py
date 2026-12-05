"""Online (Redis Serving API) vs Offline (DuckDB Silver Parquet) Feature Parity Verifier."""

from datetime import datetime, timezone
from typing import Any, Optional

import duckdb
import requests

from .iceberg import LakeSource
from .olap_queries import (
    query_exact_product_features,
    query_exact_user_features,
    query_top_trending_products,
)


def _iso_z(dt: datetime) -> str:
    utc_dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return utc_dt.isoformat().replace("+00:00", "Z")


def _headers(api_key: Optional[str]) -> dict[str, str]:
    return {"X-API-Key": api_key} if api_key else {}


def verify_feature_parity(
    conn: duckdb.DuckDBPyConnection,
    silver_events_dir: LakeSource,
    api_base_url: str,
    user_ids: list[str],
    product_ids: list[str],
    as_of_dt: datetime,
    api_key: Optional[str] = None,
    trending_limit: int = 10,
    http_session: Optional[requests.Session] = None,
    timeout_sec: float = 10.0,
) -> dict[str, Any]:
    """
    Compares Redis Online Feature Serving APIs against DuckDB Silver Parquet at identical as_of timestamp.
    Exact per-entity features must yield 0 discrepancy; Global Trending documents 5m_bucket_13_approx variance.
    """
    sess = http_session or requests.Session()
    headers = _headers(api_key)
    as_of_str = _iso_z(as_of_dt)

    user_checks: list[dict[str, Any]] = []
    product_checks: list[dict[str, Any]] = []
    mismatches: list[dict[str, Any]] = []

    for uid in user_ids:
        resp = sess.get(
            f"{api_base_url.rstrip('/')}/api/v1/features/users/{uid}",
            params={"as_of": as_of_str},
            headers=headers,
            timeout=timeout_sec,
        )
        resp.raise_for_status()
        online = resp.json()["features"]
        offline = query_exact_user_features(conn, silver_events_dir, uid, as_of_dt)

        diffs = {}
        for field in ("total_views_1h", "search_count_1h", "cart_add_count_24h"):
            if int(online[field]) != int(offline[field]):
                diffs[field] = {"online": online[field], "offline": offline[field]}

        entry = {"user_id": uid, "online": online, "offline": offline, "diffs": diffs}
        user_checks.append(entry)
        if diffs:
            mismatches.append({"entity": "user", "id": uid, "diffs": diffs})

    for pid in product_ids:
        resp = sess.get(
            f"{api_base_url.rstrip('/')}/api/v1/features/products/{pid}",
            params={"as_of": as_of_str},
            headers=headers,
            timeout=timeout_sec,
        )
        resp.raise_for_status()
        online = resp.json()["features"]
        offline = query_exact_product_features(conn, silver_events_dir, pid, as_of_dt)

        diffs = {}
        for field in ("view_count_1h", "cart_count_1h"):
            if int(online[field]) != int(offline[field]):
                diffs[field] = {"online": online[field], "offline": offline[field]}
        if abs(float(online["view_to_cart_rate_1h"]) - float(offline["view_to_cart_rate_1h"])) > 1e-4:
            diffs["view_to_cart_rate_1h"] = {
                "online": online["view_to_cart_rate_1h"],
                "offline": offline["view_to_cart_rate_1h"],
            }

        entry = {"product_id": pid, "online": online, "offline": offline, "diffs": diffs}
        product_checks.append(entry)
        if diffs:
            mismatches.append({"entity": "product", "id": pid, "diffs": diffs})

    t_resp = sess.get(
        f"{api_base_url.rstrip('/')}/api/v1/trending/products",
        params={"window": "1h", "limit": trending_limit},
        headers=headers,
        timeout=timeout_sec,
    )
    t_resp.raise_for_status()
    t_body = t_resp.json()
    online_trending = {item["product_id"]: float(item["score"]) for item in t_body.get("items", [])}
    offline_trending_rows = query_top_trending_products(conn, silver_events_dir, as_of_dt, limit=trending_limit)
    offline_trending = {row["product_id"]: float(row["score"]) for row in offline_trending_rows}

    all_pids = sorted(set(online_trending) | set(offline_trending))
    trending_comparison = [
        {
            "product_id": pid,
            "online_5m_bucket_score": online_trending.get(pid, 0.0),
            "offline_exact_1h_score": offline_trending.get(pid, 0.0),
            "delta_online_minus_offline": round(online_trending.get(pid, 0.0) - offline_trending.get(pid, 0.0), 4),
        }
        for pid in all_pids
    ]

    exact_parity_passed = len(mismatches) == 0
    return {
        "as_of": as_of_str,
        "exact_parity_passed": exact_parity_passed,
        "exact_discrepancy_count": len(mismatches),
        "mismatches": mismatches,
        "user_checks": user_checks,
        "product_checks": product_checks,
        "trending_comparison": {
            "online_granularity": t_body.get("granularity"),
            "note": "Online uses 13x5m fixed buckets (up to 65m boundary variance); offline uses exact 3600s window.",
            "items": trending_comparison,
        },
    }
