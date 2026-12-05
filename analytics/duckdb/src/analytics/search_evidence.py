"""Aggregate actual paired catalog lookups using the same search metric as Silver analytics."""

import argparse
import json
from pathlib import Path

from .connection import create_duckdb_connection


def aggregate(conn, results):
    output = {}
    for name, report in results.items():
        events = [(row["keyword"], row["result_count"]) for row in report["events"]]
        if any(type(count) is not int or count < 0 for _, count in events):
            raise ValueError("Invalid result_count in search evidence")
        conn.execute("CREATE OR REPLACE TEMP TABLE search_evidence (keyword VARCHAR, result_count BIGINT)")
        if events:
            conn.executemany("INSERT INTO search_evidence VALUES (?, ?)", events)
        total, zero = conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE result_count = 0) FROM search_evidence"
        ).fetchone()
        output[name] = {"total_searches": total, "zero_result_searches": zero,
                        "no_result_rate": zero / total if total else None}
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    args = parser.parse_args()
    with create_duckdb_connection(memory_limit="128MB", threads=1) as conn:
        print(json.dumps(aggregate(conn, json.loads(args.input.read_bytes()))))


if __name__ == "__main__":
    main()
