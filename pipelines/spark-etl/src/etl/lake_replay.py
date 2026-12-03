"""Lake DLQ preview and replay. Mongo CDC replay has its own entry point."""

from contextlib import closing, nullcontext
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sqlite3
import tempfile

from .config import parse_utc_timestamp
from .contract import Contract, parse_record
from .iceberg_lake import commit_generation, generation, writer
from .lake_input import InputError, stage_record


def _plan(root, prior, contract, now, limit):
    path = root / "quarantine.sqlite3"
    if not path.exists():
        return []
    completed = {tuple(key) for key in prior["replayed"]}
    eligible, other = [], []
    with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute("SELECT * FROM quarantine ORDER BY source_uri, source_offset, quarantine_id")
        for row in rows:
            if (row["quarantine_id"], contract.version) in completed:
                result = ("ALREADY_REPLAYED", row, None)
            elif not row["archive_verified"] or sha256(row["raw"]).hexdigest() != row["raw_sha256"]:
                result = ("RETRYABLE_ERROR", row, None)
            elif row["reason_code"] not in {"INVALID_TIMESTAMP", "INVALID_MONEY"}:
                result = ("UNRECOVERABLE", row, None)
            else:
                raw = parse_record(row["raw"])
                fixed = contract.validate(raw, now, repair=True)
                if fixed.document and contract.validate(raw, now).reason:
                    eligible.append(("RECOVERED", row, fixed.document))
                    if len(eligible) == limit:
                        break
                    continue
                result = ("UNRECOVERABLE", row, None)
            if len(other) < limit:
                other.append(result)
    return (eligible + other)[:limit]


def run_replay(config, version, limit, execute, spark_factory):
    if limit < 1:
        raise InputError("--limit must be positive")
    try:
        contract = Contract.load(version)
    except (OSError, ValueError, KeyError) as err:
        raise InputError(f"Could not load contract {version}") from err
    now = parse_utc_timestamp(config.as_of_iso)
    root = config.lake_dir / "iceberg"
    summary = {"contract_version": version, "dry_run": not execute, "items": []}
    with writer(root) if execute else nullcontext():
        prior = generation(root)
        batch = _plan(root, prior, contract, now, limit)
        candidates = [(row, document) for _, row, document in batch if document is not None]
        if execute and candidates:
            try:
                with tempfile.TemporaryDirectory(prefix="staging-", dir=root) as temp:
                    staging = Path(temp) / "replay.jsonl"
                    wanted = {}
                    with staging.open("w", encoding="utf-8") as stream:
                        for row, document in candidates:
                            day = Path(row["source_uri"]).parent.name.removeprefix("ingest_date=")
                            digest = stage_record(stream, document, row["source_uri"], row["source_offset"],
                                                  row["raw_sha256"], day)
                            wanted[row["quarantine_id"]] = (document["event_id"], digest)
                    report = {"input_files": 0, "raw_rows": len(candidates), "quarantined_rows": 0}
                    if not config.as_of_iso and prior["as_of"]:
                        config = replace(config, as_of_iso=prior["as_of"][max(prior["as_of"])])
                    spark = spark_factory(config)
                    try:
                        result = commit_generation(spark, config, root, prior, contract, staging, report,
                                                   prior["checkpoint"], now, replay_candidates=wanted)
                    finally:
                        spark.stop()
                recovered = set(result["recovered"])
                summary["iceberg"] = result["iceberg"]
            except Exception as err:
                summary["error"] = str(err)
                batch = [("RETRYABLE_ERROR" if doc else status, row, doc) for status, row, doc in batch]
            else:
                batch = [("UNRECOVERABLE" if doc and row["quarantine_id"] not in recovered else status, row, doc)
                         for status, row, doc in batch]
        for status, row, doc in batch:
            summary["items"].append({"quarantine_id": row["quarantine_id"], "event_id": row["event_id"],
                                     "outcome": status, "eligible": doc is not None})
    summary["eligible_replay_rows"] = len(candidates)
    summary["recovered_rows"] = sum(item["outcome"] == "RECOVERED" for item in summary["items"]) if execute else 0
    summary["recovery_rate"] = summary["recovered_rows"] / len(candidates) if execute and candidates else None
    return summary, int(any(item["outcome"] == "RETRYABLE_ERROR" for item in summary["items"]))
