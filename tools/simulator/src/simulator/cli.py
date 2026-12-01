"""CLI entrypoint for pushing synthetic clickstream workloads into the Ingestion API."""

import argparse
import json
import os
import sys
from typing import Optional
import requests

from .generator import SimulatorOptions, generate_events


def send_batches(
    events: list[dict],
    api_base_url: str,
    batch_size: int = 50,
    api_key: Optional[str] = None,
    timeout_sec: float = 10.0,
) -> dict[str, int]:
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


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Polyglot Clickstream Synthetic Workload Simulator")
    parser.add_argument("--sessions", type=int, default=int(os.getenv("SIM_SESSIONS", "25")))
    parser.add_argument("--users", type=int, default=int(os.getenv("SIM_USERS", "10")))
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--late-ratio", type=float, default=0.05)
    parser.add_argument("--duplicate-ratio", type=float, default=0.05)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--api-base-url", default=os.getenv("API_BASE_URL", "http://ingestion-serving-api:8080"))
    parser.add_argument("--api-key", default=os.getenv("APP_SECURITY_API_KEY") or None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    events = generate_events(
        SimulatorOptions(
            sessions=args.sessions,
            user_pool_size=args.users,
            late_ratio=args.late_ratio,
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
