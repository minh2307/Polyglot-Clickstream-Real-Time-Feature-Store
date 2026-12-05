"""Verified Bronze input and a durable, replayable quarantine for Iceberg."""

from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile

from .contract import Contract, _finite_decimal, parse_record


class InputError(ValueError):
    """A fail-closed archive or data quality error."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def atomic_json(path: Path, value: dict) -> None:
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, encoding="utf-8") as stream:
        temp = Path(stream.name)
        try:
            json.dump(value, stream, sort_keys=True, separators=(",", ":"), allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temp, path)
            with closing_fd(path.parent) as fd:
                os.fsync(fd)
        finally:
            temp.unlink(missing_ok=True)


@contextmanager
def closing_fd(path: Path):
    fd = os.open(path, os.O_RDONLY)
    try:
        yield fd
    finally:
        os.close(fd)


@contextmanager
def quarantine(root: Path):
    # Read-only replay preview never opens this context.
    with closing(sqlite3.connect(root / "quarantine.sqlite3")) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("""
            CREATE TABLE IF NOT EXISTS quarantine (
                quarantine_id TEXT PRIMARY KEY,
                event_id TEXT,
                source_uri TEXT NOT NULL,
                source_offset INTEGER NOT NULL,
                reason_code TEXT NOT NULL,
                contract_version TEXT NOT NULL,
                raw_sha256 TEXT NOT NULL,
                quarantined_at TEXT NOT NULL,
                raw BLOB NOT NULL,
                archive_verified INTEGER NOT NULL
            )
        """)
        yield db


def reject(db, source, offset, raw, doc, reason, version, *, verified=False):
    raw_sha = sha256(raw).hexdigest()
    key = sha256(json.dumps([source, offset, raw_sha, version, reason]).encode()).hexdigest()
    event_id = doc.get("event_id") if doc else None
    db.execute("""
        INSERT INTO quarantine VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(quarantine_id) DO UPDATE SET archive_verified = max(archive_verified, excluded.archive_verified)
    """, (key, event_id if isinstance(event_id, str) else None, source, offset, reason, version, raw_sha,
          utc_now(), raw, int(verified)))
    return key


@dataclass(frozen=True)
class ArchiveBatch:
    seq: int
    date: str
    path: Path
    source: str
    digest: str
    count: int

    @property
    def checkpoint(self):
        return {"batch_seq": self.seq, "ingest_date": self.date, "sha256": self.digest, "event_count": self.count}


def archive_batches(config, index: Path | None) -> list[ArchiveBatch]:
    if index is not None:
        try:
            docs = json.loads(index.read_text(encoding="utf-8"))
        except (OSError, ValueError) as err:
            raise InputError(f"Could not read Bronze archive index: {err}") from err
    else:
        uri = os.getenv("BRONZE_MONGO_URI")
        if not uri:
            raise InputError("Set BRONZE_MONGO_URI or provide --archive-index for committed Bronze")
        from pymongo import MongoClient
        from pymongo.errors import PyMongoError

        try:
            with MongoClient(uri, serverSelectionTimeoutMS=5_000) as mongo:
                docs = list(mongo.get_default_database().bronze_archive_watermarks.find({}, {"_id": 0}))
        except (PyMongoError, ValueError) as err:
            raise InputError("Could not read Bronze archive watermarks") from err
    if not isinstance(docs, list) or any(not isinstance(doc, dict) for doc in docs):
        raise InputError("Bronze archive index must contain an array of batch records")
    if any(type(doc.get("batch_seq")) is not int for doc in docs):
        raise InputError("Bronze watermark has an invalid batch sequence")
    bronze = config.bronze_dir.resolve()
    batches = []
    seen = set()
    prev_end = None
    for seq, doc in enumerate(sorted(docs, key=lambda doc: doc["batch_seq"]), 1):
        try:
            day = doc["ingest_date"]
            path = (bronze / doc["file_path"]).resolve()
            relative = path.relative_to(bronze)
            count = doc["event_count"]
            digest = doc["sha256"]
            if (doc["batch_seq"] != seq or doc["prev_batch_seq"] != seq - 1
                    or doc["archive_status"] != "COMMITTED"
                    or type(count) is not int or count <= 0 or not re.fullmatch(r"[0-9a-f]{64}", digest)
                    or date.fromisoformat(day).isoformat() != day or relative.parent != Path(f"ingest_date={day}")
                    or relative.suffix != ".jsonl" or relative in seen
                    or (index is None and doc["prev_end_cluster_time"] != prev_end)):
                raise ValueError("Invalid archive Watermark")
            prev_end = doc.get("end_cluster_time")
        except (KeyError, ValueError, TypeError, OSError) as err:
            raise InputError(f"Invalid or non-contiguous COMMITTED Bronze watermark at batch {seq}") from err
        seen.add(relative)
        # Keep the archive URI portable across the same lake mounted at different absolute paths.
        batches.append(ArchiveBatch(seq, day, path, "bronze/" + relative.as_posix(), digest, count))
    if index is not None:
        discovered = {path.relative_to(bronze) for path in bronze.glob("ingest_date=*/*.jsonl")}
        if seen != discovered:
            raise InputError("Bronze archive index and fixture files do not match")
    elif not batches and any(bronze.glob("ingest_date=*/*.jsonl")):
        raise InputError("Bronze files exist but no archive watermark is committed")
    return batches


def content_digest(document) -> str:
    # Operational provenance may differ between deliveries of the same business event.
    business = {key: value for key, value in document.items() if key != "trace_id"}
    return sha256(json.dumps(business, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                             default=_finite_decimal).encode()).hexdigest()


def stage_record(stream, document, source, offset, raw_sha, ingest_date) -> str:
    doc_json = json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=_finite_decimal)
    content_sha = content_digest(document)
    stream.write(json.dumps({
        "raw_json": doc_json, "ingest_date_str": ingest_date,
        "_source_uri": source, "_source_offset": offset, "_raw_sha256": raw_sha,
        "_content_sha256": content_sha, "_ingest_version": document["ingested_at"],
    }, ensure_ascii=False) + "\n")
    return content_sha


def stage_bronze(config, root, index, contract: Contract, as_of, previous, staging):
    report = {"contract_version": contract.version, "as_of": as_of.isoformat(), "raw_rows": 0,
              "quarantined_rows": 0, "input_files": 0,
              "verified_bronze_rows": 0, "verified_quarantined_rows": 0, "missing": dict.fromkeys(contract.null_fields, 0),
              "legacy": {"schema_version": 0, "source": 0}, "reasons": {}, "duplicate_event_ids": 0,
              "status": "FAILED"}
    checkpoint = dict(previous)
    try:
        batches = archive_batches(config, index)
        indexed = {batch.source: batch.checkpoint for batch in batches}
        if any(indexed.get(key) != value for key, value in previous.items()):
            raise InputError("A published Bronze batch is missing or its watermark changed")
        with staging.open("w", encoding="utf-8") as stream, quarantine(root) as db:
            db.execute("CREATE TEMP TABLE batch_quarantine (quarantine_id TEXT PRIMARY KEY)")
            db.execute("CREATE TEMP TABLE source_ids (event_id TEXT PRIMARY KEY)")
            for batch in batches:
                if batch.source in previous or (config.ingest_date and config.ingest_date != batch.date):
                    continue
                report["input_files"] += 1
                db.execute("DELETE FROM batch_quarantine")
                digest = sha256()
                offset = 0
                count = 0
                quarantined_before = report["quarantined_rows"]
                with batch.path.open("rb") as bronze:
                    for line in bronze:
                        count += 1
                        digest.update(line)
                        raw = line.removesuffix(b"\n").removesuffix(b"\r")
                        doc = parse_record(raw)
                        report["raw_rows"] += 1
                        for key in contract.null_fields:
                            if doc is None or doc.get(key) is None:
                                report["missing"][key] += 1
                        result = contract.validate(doc, as_of)
                        if result.reason:
                            key = reject(db, batch.source, offset, raw, doc, result.reason, contract.version)
                            db.execute("INSERT OR IGNORE INTO batch_quarantine VALUES (?)", (key,))
                            report["quarantined_rows"] += 1
                            report["reasons"][result.reason] = report["reasons"].get(result.reason, 0) + 1
                        else:
                            inserted = db.execute("INSERT OR IGNORE INTO source_ids VALUES (?)", (result.document["event_id"],))
                            report["duplicate_event_ids"] += int(inserted.rowcount == 0)
                            stage_record(stream, result.document, batch.source, offset, sha256(raw).hexdigest(), batch.date)
                            for key in result.legacy:
                                report["legacy"][key] += 1
                        offset += len(line)
                # Keep record errors for diagnosis even when the batch watermark fails.
                db.commit()
                if digest.hexdigest() != batch.digest or count != batch.count:
                    raise InputError(f"Invalid SHA-256 or row count on Bronze batch {batch.seq}")
                db.execute("""UPDATE quarantine SET archive_verified = 1
                              WHERE quarantine_id IN (SELECT quarantine_id FROM batch_quarantine)""")
                db.commit()
                report["verified_bronze_rows"] += count
                report["verified_quarantined_rows"] += report["quarantined_rows"] - quarantined_before
                checkpoint[batch.source] = batch.checkpoint
        failed = contract.failed_null_fields(report["missing"], report["raw_rows"])
        if failed:
            raise InputError(f"Bronze null-rate gate failed for {', '.join(failed)}")
        report["status"] = "PASSED"
    except (InputError, OSError) as err:
        report["error"] = str(err)
        raise InputError(str(err)) from err
    finally:
        atomic_json(root / "dq-report.json", report)
    return checkpoint, report
