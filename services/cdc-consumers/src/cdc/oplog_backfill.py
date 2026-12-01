"""Watermark-based backfill utility when MongoDB Oplog history is lost."""

import argparse
from datetime import datetime, timezone
import json
import logging
import sys
from typing import Callable, Optional
from pymongo import MongoClient
from pymongo.database import Database
from .bronze_sink import BronzeArchiveSink
from .change_stream_runner import ChangeEventRecord
from .checkpoints import CheckpointStore, DeadLetterRepository
from .config import CdcSettings
from .logging_utils import get_logger, log_event


def backfill_by_ingested_watermark(
    db: Database,
    since_ingested_at: datetime,
    sink_handler: Callable[[ChangeEventRecord], None],
    flush_fn: Callable[[], None],
    logger: Optional[logging.Logger] = None,
    until_ingested_at: Optional[datetime] = None,
) -> int:
    """Reads MongoDB events strictly ordered by ingested_at after ChangeStreamHistoryLost."""
    log = logger or get_logger("oplog-backfill")
    query: dict = {"ingested_at": {"$gte": since_ingested_at}}
    if until_ingested_at is not None:
        query["ingested_at"]["$lte"] = until_ingested_at

    count = 0
    cursor = db["events"].find(query).sort("ingested_at", 1)
    for doc in cursor:
        rec = ChangeEventRecord(
            resume_token={"_backfill": str(doc.get("event_id"))},
            cluster_time=None,
            full_document=doc,
        )
        sink_handler(rec)
        count += 1
    flush_fn()
    log_event(
        log,
        logging.INFO,
        "Completed oplog backfill by ingested_at watermark",
        events_backfilled=count,
        since=since_ingested_at.astimezone(timezone.utc).isoformat(),
    )
    return count


def _parse_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill Bronze JSONL archive by ingested_at watermark")
    parser.add_argument("--since-utc", default=None, help="Inclusive ISO-8601 UTC start timestamp")
    parser.add_argument("--until-utc", default=None, help="Optional inclusive ISO-8601 UTC end timestamp")
    parser.add_argument("--execute", action="store_true", help="Execute backfill instead of dry checkpoint inspect")
    args = parser.parse_args(argv)

    settings = CdcSettings.from_env()
    logger = get_logger("oplog-backfill")
    client = MongoClient(settings.mongo_uri)
    try:
        db = client[settings.mongo_db]
        cp = db["cdc_checkpoints"].find_one({"_id": "cdc-cold-consumer"})
        backfilled = 0
        if args.execute:
            if not args.since_utc:
                raise ValueError("--since-utc is required when --execute is set")
            sink = BronzeArchiveSink(
                db=db,
                bronze_dir=settings.bronze_dir,
                checkpoint_store=CheckpointStore(db),
                dlq_repo=DeadLetterRepository(db),
                logger=logger,
            )
            backfilled = backfill_by_ingested_watermark(
                db=db,
                since_ingested_at=_parse_utc(args.since_utc),
                until_ingested_at=_parse_utc(args.until_utc) if args.until_utc else None,
                sink_handler=sink.handle_change,
                flush_fn=sink.flush,
                logger=logger,
            )
        summary = {"has_checkpoint": cp is not None, "events_backfilled": backfilled, "executed": args.execute}
        log_event(logger, logging.INFO, "Completed oplog backfill inspection/run", **summary)
        print(json.dumps(summary))
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
