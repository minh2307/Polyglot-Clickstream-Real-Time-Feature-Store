"""Dead-letter queue replay utility for CDC consumers."""

import argparse
import json
import logging
import os
import sys
from typing import Callable, Optional
from pymongo import MongoClient
from pymongo.database import Database
import redis
from .bronze_sink import BronzeArchiveSink
from .change_stream_runner import ChangeEventRecord
from .checkpoints import CheckpointStore, DeadLetterRepository
from .config import CdcSettings
from .hot_sink import HotRedisSink
from .logging_utils import get_logger, log_event


def replay_pending_dlq(
    db: Database,
    consumer_name: str,
    handler: Callable[[dict], None],
    logger: logging.Logger,
    limit: int = 500,
) -> int:
    """Replays PENDING_REPLAY entries for a consumer and marks them REPLAYED on success."""
    repo = DeadLetterRepository(db)
    pending = repo.find_pending(consumer_name=consumer_name, limit=limit)
    replayed = 0
    for entry in pending:
        handler(entry["raw_document"])
        repo.mark_replayed(entry["_id"])
        replayed += 1
        log_event(
            logger,
            logging.INFO,
            "Replayed DLQ event",
            consumer=consumer_name,
            event_id=entry.get("event_id"),
        )
    return replayed


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect or replay PENDING_REPLAY events from dead_letter_events")
    parser.add_argument("--consumer", choices=["cdc-cold-consumer", "cdc-hot-consumer"], default=None)
    parser.add_argument("--execute", action="store_true", help="Replay pending DLQ items instead of dry inspect")
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument("--key-prefix", default=os.getenv("REDIS_KEY_PREFIX", ""))
    args = parser.parse_args(argv)

    settings = CdcSettings.from_env()
    logger = get_logger("dlq-replay")
    client = MongoClient(settings.mongo_uri)
    try:
        db = client[settings.mongo_db]
        repo = DeadLetterRepository(db)
        pending = repo.find_pending(consumer_name=args.consumer, limit=args.limit)
        replayed = 0

        if args.execute and pending:
            cp_store = CheckpointStore(db)
            targets = [args.consumer] if args.consumer else ["cdc-cold-consumer", "cdc-hot-consumer"]
            for target in targets:
                if target == "cdc-cold-consumer":
                    sink = BronzeArchiveSink(
                        db=db,
                        bronze_dir=settings.bronze_dir,
                        checkpoint_store=cp_store,
                        dlq_repo=repo,
                        logger=logger,
                    )
                    replayed += replay_pending_dlq(
                        db,
                        target,
                        lambda doc: sink.handle_change(
                            ChangeEventRecord(resume_token={"_dlq": str(doc.get("event_id"))}, cluster_time=None, full_document=doc)
                        ),
                        logger,
                        limit=args.limit,
                    )
                    sink.flush()
                elif target == "cdc-hot-consumer":
                    r_client = redis.Redis(host=settings.redis_host, port=settings.redis_port, decode_responses=True)
                    try:
                        r_client.ping()
                        hot_sink = HotRedisSink(
                            db=db,
                            redis_client=r_client,
                            checkpoint_store=cp_store,
                            dlq_repo=repo,
                            logger=logger,
                            key_prefix=args.key_prefix,
                            abandon_timeout_sec=settings.abandon_timeout_sec,
                            checkout_timeout_sec=settings.checkout_timeout_sec,
                            commit_checkpoints=False,
                        )
                        replayed += replay_pending_dlq(
                            db,
                            target,
                            lambda doc: hot_sink.handle_change(
                                ChangeEventRecord(resume_token={"_dlq": str(doc.get("event_id"))}, cluster_time=None, full_document=doc)
                            ),
                            logger,
                            limit=args.limit,
                        )
                    finally:
                        r_client.close()

        summary = {"consumer": args.consumer or "all", "pending_found": len(pending), "replayed": replayed, "executed": args.execute}
        log_event(logger, logging.INFO, "Completed DLQ inspection/replay", **summary)
        print(json.dumps(summary))
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
