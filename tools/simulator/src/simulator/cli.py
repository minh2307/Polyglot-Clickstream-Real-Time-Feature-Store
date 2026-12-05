"""CLI entrypoint for pushing synthetic clickstream workloads into the Ingestion API."""

import argparse
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import random
import sys
from typing import Optional

from .generator import SimulatorOptions, generate_events


def send_batches(
    events: list[dict],
    api_base_url: str,
    batch_size: int = 50,
    api_key: Optional[str] = None,
    timeout_sec: float = 10.0,
) -> dict[str, int]:
    import requests

    session = requests.Session()
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["X-API-Key"] = api_key

    url = f"{api_base_url.rstrip('/')}/api/v1/events/batch"
    summary = {"sent": 0, "accepted": 0, "duplicate": 0, "rejected": 0, "retryable_error": 0, "batches": 0}
    for idx in range(0, len(events), batch_size):
        chunk = events[idx : idx + batch_size]
        resp = session.post(url, json={"events": chunk}, headers=headers, timeout=timeout_sec)
        resp.raise_for_status()
        body = resp.json()
        summary["batches"] += 1
        summary["sent"] += len(chunk)
        summary["accepted"] += int(body.get("accepted_count", 0))
        summary["duplicate"] += int(body.get("duplicate_count", 0))
        summary["rejected"] += int(body.get("rejected_count", 0))
        summary["retryable_error"] += int(body.get("retryable_error_count", 0))
    return summary


def write_fixture(args: argparse.Namespace, anchor: datetime, late_rate: Decimal) -> None:
    generated = generate_events(
        SimulatorOptions(sessions=args.events, user_pool_size=args.users, late_ratio=0,
                         duplicate_ratio=args.duplicate_ratio, seed=args.seed),
        anchor, deterministic_limit=args.events,
    )
    events = generated[:args.events]
    rng = random.Random(args.seed)
    dirty = sorted(rng.sample(range(args.events), int(args.events * args.dirty_rate)))
    late = sorted(rng.sample(range(args.events), int(args.events * late_rate)))
    late_indices = set(late)
    for i, event in enumerate(events):
        timestamp = datetime.fromisoformat(event["event_timestamp"])
        timestamp = anchor - (anchor - timestamp) / 8
        if i in late_indices:
            timestamp -= timedelta(minutes=10)
        event["event_timestamp"] = timestamp.isoformat().replace("+00:00", "Z")
    for i in dirty:
        events[i]["payload"] = {}
    encoded = "".join(json.dumps(e, sort_keys=True, separators=(",", ":")) + "\n" for e in events).encode("utf-8")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(encoded)
    manifest = {
        "seed": args.seed, "events": args.events, "users": args.users,
        "base_time": anchor.isoformat().replace("+00:00", "Z"),
        "dirty_rate": float(args.dirty_rate), "late_rate": float(late_rate),
        "duplicate_ratio": args.duplicate_ratio,
        "dirty_indices": dirty, "late_indices": late,
        "truncated_sessions": [generated[args.events]["session_id"]] if len(generated) > args.events else [],
        "dataset_sha256": hashlib.sha256(encoded).hexdigest(),
    }
    args.output.with_suffix(".manifest.json").write_bytes(
        (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode("utf-8")
    )


def decimal_argument(value: str) -> Decimal:
    try:
        return Decimal(value)
    except InvalidOperation as error:
        raise argparse.ArgumentTypeError("expected a decimal number") from error


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Polyglot Clickstream Synthetic Workload Simulator")
    parser.add_argument("--sessions", type=int, default=int(os.getenv("SIM_SESSIONS", "25")))
    parser.add_argument("--users", type=int, default=int(os.getenv("SIM_USERS", "10")))
    parser.add_argument("--batch-size", type=int, default=50)
    late = parser.add_mutually_exclusive_group()
    late.add_argument("--late-ratio", type=decimal_argument)
    late.add_argument("--late-rate", type=decimal_argument)
    parser.add_argument("--events", type=int)
    parser.add_argument("--dirty-rate", type=decimal_argument)
    parser.add_argument("--base-time")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--duplicate-ratio", type=float, default=0.05)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--api-base-url", default=os.getenv("API_BASE_URL", "http://ingestion-serving-api:8080"))
    parser.add_argument("--api-key", default=os.getenv("APP_SECURITY_API_KEY") or None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    late_rate = args.late_rate if args.late_rate is not None else args.late_ratio
    late_rate = Decimal("0.05") if late_rate is None else late_rate
    if any(value is not None for value in (args.events, args.output, args.base_time, args.late_rate, args.dirty_rate)):
        if args.events is None or args.events < 0 or args.output is None or args.base_time is None:
            parser.error("offline generation requires --events N (N >= 0), --base-time ISO_UTC and --output PATH")
        args.dirty_rate = Decimal(0) if args.dirty_rate is None else args.dirty_rate
        if args.seed < 0 or args.users < 1 or not 0 <= args.duplicate_ratio <= 1:
            parser.error("offline generation requires a nonnegative seed, positive users and duplicate ratio in [0,1]")
        if not all(rate.is_finite() and 0 <= rate <= 1 for rate in (late_rate, args.dirty_rate)):
            parser.error("dirty and late rates must be in [0,1]")
        try:
            anchor = datetime.fromisoformat(args.base_time)
            if anchor.tzinfo is None or anchor.utcoffset() != timedelta(0) or "T" not in args.base_time:
                raise ValueError
            write_fixture(args, anchor, late_rate)
        except (ValueError, OverflowError):
            parser.error("--base-time must be a supported ISO-8601 UTC timestamp")
        return 0

    events = generate_events(
        SimulatorOptions(
            sessions=args.sessions,
            user_pool_size=args.users,
            late_ratio=float(late_rate),
            duplicate_ratio=args.duplicate_ratio,
            seed=args.seed,
        )
    )
    if args.dry_run:
        print(json.dumps({"dry_run": True, "generated_events": len(events), "sample": events[:2]}, indent=2))
        return 0

    result = send_batches(
        events=events,
        api_base_url=args.api_base_url,
        batch_size=args.batch_size,
        api_key=args.api_key,
    )
    print(json.dumps(result))
    return 0 if result["rejected"] == 0 and result["retryable_error"] == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
