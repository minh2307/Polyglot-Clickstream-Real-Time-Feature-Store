"""CLI entrypoint orchestrating Bronze -> Silver -> Gold PySpark batch pipeline."""

import argparse
from dataclasses import asdict
import json
from pathlib import Path
import sys
from time import perf_counter
from typing import Optional

from .bronze_to_silver import run_bronze_to_silver
from .config import EtlConfig
from .contract import DEFAULT_VERSION
from .iceberg_lake import compact, iceberg_conf, run_iceberg
from .lake_input import InputError
from .lake_replay import run_replay
from .silver_to_gold import run_silver_to_gold
from .spark_session import create_spark_session


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Polyglot Clickstream PySpark ETL")
    parser.add_argument("command", choices=("run", "compact", "dlq-replay"), nargs="?", default="run")
    parser.add_argument("--storage", choices=("parquet", "iceberg"), default=None)
    parser.add_argument("--archive-index", type=Path, help="Committed Bronze metadata for an offline fixture")
    parser.add_argument("--contract-version", default=None)
    parser.add_argument("--limit", type=int, default=None, help="Maximum lake quarantine items to preview or replay")
    parser.add_argument("--execute", action="store_true", help="Publish repairs from lake DLQ replay")
    parser.add_argument(
        "--step",
        choices=["all", "bronze-to-silver", "silver-to-gold"],
        default="all",
        help="ETL stage to run",
    )
    parser.add_argument("--ingest-date", default=None, help="Optional YYYY-MM-DD Bronze ingest_date partition")
    parser.add_argument("--target-date", default=None, help="Optional YYYY-MM-DD target event_date for Gold")
    parser.add_argument("--as-of", default=None, help="Optional explicit ISO-8601 UTC timestamp for Gold features")
    args = parser.parse_args(argv)
    if args.command == "dlq-replay" and (args.contract_version is None or args.limit is None or args.limit < 1):
        parser.error("dlq-replay requires --contract-version and a positive --limit")
    if args.command != "dlq-replay" and (args.limit is not None or args.execute):
        parser.error("--limit and --execute apply to dlq-replay")
    if args.command != "run" and args.storage == "parquet":
        parser.error("This command requires Iceberg")
    return args


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    config = EtlConfig.from_env(
        ingest_date=args.ingest_date,
        target_date=args.target_date,
        as_of_iso=args.as_of,
    )
    def spark_factory(cfg):
        return create_spark_session(
            master=cfg.spark_master,
            driver_memory=cfg.driver_memory,
            shuffle_partitions=cfg.shuffle_partitions,
            extra_conf=iceberg_conf(cfg) if args.storage == "iceberg" or args.command != "run" else None,
        )

    try:
        if args.command == "dlq-replay":
            summary, code = run_replay(config, args.contract_version, args.limit, args.execute, spark_factory)
            print(json.dumps(summary, default=str))
            return code
        started = perf_counter()
        spark = spark_factory(config)
        startup_ms = (perf_counter() - started) * 1000
    except InputError as err:
        print(str(err), file=sys.stderr)
        return 2
    summary: dict[str, object] = {"step": args.step}
    try:
        if args.command == "compact":
            summary = compact(spark, config)
            summary.setdefault("timing_ms", {})["startup"] = startup_ms
            print(json.dumps(summary, default=str))
            return 0
        if args.storage == "iceberg":
            summary = run_iceberg(spark, config, args.archive_index, args.contract_version or DEFAULT_VERSION, args.step)
            summary["timing_ms"]["startup"] = startup_ms
            print(json.dumps(summary, default=str))
            return 0
        if args.step in ("all", "bronze-to-silver"):
            b2s = run_bronze_to_silver(spark, config)
            summary["bronze_to_silver"] = asdict(b2s)
        if args.step in ("all", "silver-to-gold"):
            s2g = run_silver_to_gold(spark, config)
            summary["silver_to_gold"] = asdict(s2g)
    except InputError as err:
        print(str(err), file=sys.stderr)
        return 2
    finally:
        spark.stop()

    print(json.dumps(summary, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
