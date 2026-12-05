"""Reconcile exact trending against finalized-policy eligibility and full Silver."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from .connection import create_duckdb_connection
from .iceberg import load_iceberg, published_tables

SQL = """
WITH unique_events AS (
    SELECT DISTINCT ON (event_id) event_id, event_type, product_id, items_json
    FROM phase11_silver
    WHERE epoch_ms(event_timestamp) BETWEEN ? AND ?
), weighted AS (
    SELECT event_id,
           CASE event_type WHEN 'product_view' THEN 1 WHEN 'add_to_cart' THEN 3
                           WHEN 'checkout_started' THEN 4 WHEN 'checkout_completed' THEN 5 END AS score,
           CASE WHEN event_type IN ('product_view', 'add_to_cart')
                THEN json_array(json_object('product_id', product_id))
                ELSE CAST(items_json AS JSON) END AS items
    FROM unique_events
), unique_products AS (
    SELECT DISTINCT event_id, score, json_extract_string(item.value, '$.product_id') AS product_id
    FROM weighted, LATERAL json_each(items) AS item
    WHERE score IS NOT NULL AND COALESCE(json_extract_string(item.value, '$.product_id'), '') <> ''
)
SELECT product_id, SUM(score) FILTER (WHERE NOT list_contains(?, event_id)), SUM(score)
FROM unique_products
GROUP BY product_id
ORDER BY product_id
"""


def reconcile(conn, silver, cutoff, catalog, online, rejected):
    elapsed = cutoff - datetime(1970, 1, 1, tzinfo=timezone.utc)
    end_ms, remainder = divmod(elapsed, timedelta(milliseconds=1))
    silver.create_view("phase11_silver", replace=True)
    try:
        scores = conn.execute(SQL, [end_ms - 3_600_000 + bool(remainder), end_ms, list(rejected)]).fetchall()
    finally:
        conn.execute("DROP VIEW phase11_silver")
    offline = {product: (eligible or 0, full) for product, eligible, full in scores}
    products = sorted(set(catalog) | online.keys() | offline.keys())
    deltas, full_deltas = [], []
    for product in products:
        actual = online.get(product, 0)
        eligible, full = offline.get(product, (0, 0))
        deltas.append(dict(product_id=product, online_score=actual, offline_score=eligible,
                           delta_online_minus_offline=actual - eligible))
        full_deltas.append(dict(product_id=product, online_score=actual, offline_score=full,
                                delta_online_minus_offline=actual - full))

    def errors(rows):
        differences = [abs(row["delta_online_minus_offline"]) for row in rows]
        return (sum(differences) / len(differences) if differences else 0, max(differences, default=0))

    mae, maximum = errors(deltas)
    full_mae, full_max = errors(full_deltas)
    return dict(trending_deltas=deltas, trending_mae=mae, trending_max_abs_delta=maximum,
                trending_full_silver_deltas=full_deltas, trending_full_silver_mae=full_mae,
                trending_full_silver_max_abs_delta=full_max,
                late_beyond_watermark=sum(reason == "post_watermark" for reason in rejected.values()),
                out_of_bounds=sum(reason == "out_of_bounds" for reason in rejected.values()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--iceberg", action="store_true")
    args = parser.parse_args()
    evidence = json.loads(args.evidence.read_bytes())
    cutoff = datetime.fromisoformat(evidence["as_of"])
    with create_duckdb_connection(memory_limit="512MB", threads=2) as conn:
        if args.iceberg:
            load_iceberg(conn)
            silver = published_tables(args.lake)["events"]
            relation = conn.sql(f"SELECT * FROM iceberg_scan(?, snapshot_from_id={silver.snapshot_id})",
                                params=[str(silver.metadata)])
        else:
            source = str(args.lake / "silver/events/*/*.parquet")
            relation = conn.read_parquet(source, hive_partitioning=True)
        print(json.dumps(reconcile(conn, relation, cutoff, evidence["catalog"], evidence["scores"],
                                   evidence["rejected"]), ensure_ascii=False))


if __name__ == "__main__":
    main()
