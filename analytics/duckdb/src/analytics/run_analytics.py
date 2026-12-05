"""CLI entrypoint for DuckDB OLAP summaries and Online/Offline Feature Parity verification."""

import argparse
import json
from pathlib import Path
import sys
from typing import Optional

from .config import AnalyticsConfig, parse_utc_as_of
from .connection import create_duckdb_connection
from .iceberg import load_iceberg, published_tables
from .feature_parity import verify_feature_parity
from .pit_dataset import write_dataset
from .olap_queries import (
    query_conversion_funnel_summary,
    query_search_no_result_rate,
    query_top_trending_products,
    query_user_behavior_summary,
)


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run DuckDB OLAP Analytics & Parity Verification")
    parser.add_argument("--storage", choices=("parquet", "iceberg"), default="parquet")
    parser.add_argument("--mode", choices=["summary", "parity", "all", "pit-dataset"], default="summary")
    parser.add_argument("--as-of", default=None, help="Explicit ISO-8601 UTC timestamp")
    parser.add_argument("--users", nargs="*", default=[], help="User IDs for exact feature parity verification")
    parser.add_argument("--products", nargs="*", default=[], help="Product IDs for exact feature parity verification")
    parser.add_argument("--api-base-url", default=None, help="Override Online Serving API base URL")
    parser.add_argument("--limit", type=int, default=10, help="Top N limit for trending and summary tables")
    parser.add_argument("--snapshot-id", type=int)
    parser.add_argument("--anchors", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--label-through", help="UTC observation cutoff for labels derived from Silver")
    args = parser.parse_args(argv)
    if args.mode == "pit-dataset" and not all((args.snapshot_id, args.anchors, args.output)):
        parser.error("pit-dataset requires --snapshot-id, --anchors and --output")
    return args


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    cfg = AnalyticsConfig.from_env(api_base_url=args.api_base_url, as_of_iso=args.as_of)
    as_of_dt = parse_utc_as_of(cfg.as_of_iso)

    conn = create_duckdb_connection(memory_limit=cfg.memory_limit, threads=cfg.threads)
    output: dict[str, object] = {"as_of": as_of_dt.isoformat().replace("+00:00", "Z")}
    exit_code = 0

    try:
        if args.mode == "pit-dataset":
            print(json.dumps(write_dataset(conn, cfg.lake_dir, args.snapshot_id, args.anchors,
                                           args.output, args.label_through)))
            return 0
        silver, funnel = cfg.silver_events_dir, cfg.gold_funnel_dir
        if args.storage == "iceberg":
            load_iceberg(conn)
            tables = published_tables(cfg.lake_dir)
            silver, funnel = tables["events"], tables["conversion_funnel_daily"]
        if args.mode in ("summary", "all"):
            output["olap_summary"] = {
                "top_trending_products": query_top_trending_products(
                    conn, silver, as_of_dt, limit=args.limit
                ),
                "conversion_funnel_daily": query_conversion_funnel_summary(conn, funnel),
                "search_no_result_rate": query_search_no_result_rate(
                    conn, silver, limit=args.limit
                ),
                "user_behavior_summary": query_user_behavior_summary(
                    conn, silver, limit=args.limit
                ),
            }

        if args.mode in ("parity", "all"):
            parity_report = verify_feature_parity(
                conn=conn,
                silver_events_dir=silver,
                api_base_url=cfg.api_base_url,
                user_ids=args.users,
                product_ids=args.products,
                as_of_dt=as_of_dt,
                api_key=cfg.api_key,
                trending_limit=args.limit,
            )
            output["feature_parity"] = parity_report
            if not parity_report["exact_parity_passed"]:
                exit_code = 2
    finally:
        conn.close()

    print(json.dumps(output, indent=2))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
