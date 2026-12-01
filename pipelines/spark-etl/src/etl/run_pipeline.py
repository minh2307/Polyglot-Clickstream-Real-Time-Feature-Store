"""CLI entrypoint orchestrating Bronze -> Silver -> Gold PySpark batch pipeline."""

import argparse
from dataclasses import asdict
import json
import sys
from typing import Optional

from .bronze_to_silver import run_bronze_to_silver
from .config import EtlConfig
from .silver_to_gold import run_silver_to_gold
from .spark_session import create_spark_session


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Polyglot Clickstream PySpark ETL")
    parser.add_argument(
        "--step",
        choices=["all", "bronze-to-silver", "silver-to-gold"],
        default="all",
        help="ETL stage to run",
    )
    parser.add_argument("--ingest-date", default=None, help="Optional YYYY-MM-DD Bronze ingest_date partition")
    parser.add_argument("--target-date", default=None, help="Optional YYYY-MM-DD target event_date for Gold")
    parser.add_argument("--as-of", default=None, help="Optional explicit ISO-8601 UTC timestamp for Gold features")
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    config = EtlConfig.from_env(
        ingest_date=args.ingest_date,
        target_date=args.target_date,
        as_of_iso=args.as_of,
    )
    spark = create_spark_session(
        master=config.spark_master,
        driver_memory=config.driver_memory,
        shuffle_partitions=config.shuffle_partitions,
    )
    summary: dict[str, object] = {"step": args.step}
    try:
        if args.step in ("all", "bronze-to-silver"):
            b2s = run_bronze_to_silver(spark, config)
            summary["bronze_to_silver"] = asdict(b2s)
        if args.step in ("all", "silver-to-gold"):
            s2g = run_silver_to_gold(spark, config)
            summary["silver_to_gold"] = asdict(s2g)
    finally:
        spark.stop()

    print(json.dumps(summary, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
