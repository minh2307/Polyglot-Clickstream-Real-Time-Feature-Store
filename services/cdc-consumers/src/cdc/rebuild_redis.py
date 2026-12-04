"""Redis Online Feature Store & Cart State Rebuild Runbook implementation ([P1-02])."""

from datetime import datetime, timedelta, timezone
import logging
import time
from typing import Optional
from pymongo import MongoClient
from pymongo.database import Database
from pymongo.read_concern import ReadConcern
import redis
from .change_stream_runner import ChangeEventRecord
from .checkpoints import CheckpointStore, DeadLetterRepository
from .config import CdcSettings
from .hot_sink import HotRedisSink, to_epoch_ms
from .logging_utils import get_logger, log_event

STEP_PRIORITY = {
    "product_view": 1,
    "search_query": 1,
    "filter_applied": 1,
    "add_to_cart": 2,
    "remove_from_cart": 3,
    "checkout_started": 4,
    "checkout_completed": 5,
    "cart_abandon": 6,
}


def rebuild_redis_from_mongo(
    db: Database,
    redis_client: redis.Redis,
    lookback_hours: int = 24,
    key_prefix: str = "",
    abandon_timeout_sec: int = 1800,
    checkout_timeout_sec: int = 900,
    now_ms: Optional[int] = None,
    logger: Optional[logging.Logger] = None,
    ingest_cutoff: datetime | None = None,
) -> int:
    """Reconstructs Redis online features, recent views, sessions, and active carts deterministically."""
    log = logger or get_logger("redis-rebuild")
    ref_now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    cutoff_dt = datetime.fromtimestamp(ref_now_ms / 1000.0, tz=timezone.utc) - timedelta(hours=lookback_hours)

    if ingest_cutoff is not None and ingest_cutoff.tzinfo is None:
        raise ValueError("A durable ingest cutoff requires a timezone")

    # Clear target Redis namespace safely (or full DB when prefix is empty)
    if key_prefix:
        cursor = 0
        while True:
            cursor, keys = redis_client.scan(cursor=cursor, match=f"{key_prefix}*", count=500)
            if keys:
                redis_client.delete(*keys)
            if cursor == 0:
                break
    else:
        redis_client.flushdb()

    # Load recent events from durable MongoDB events collection sorted deterministically
    events = db["events"]
    query = {"event_timestamp": {"$gte": cutoff_dt}}
    if ingest_cutoff is not None:
        query["ingested_at"] = {"$lte": ingest_cutoff}
        events = events.with_options(read_concern=ReadConcern("majority"))
    docs = list(events.find(query))
    docs.sort(
        key=lambda d: (
            to_epoch_ms(d["event_timestamp"]),
            STEP_PRIORITY.get(d.get("event_type", ""), 99),
            str(d.get("event_id", "")),
        )
    )

    # Identify sessions with already emitted cart_abandon or completed checkout
    cp_store = CheckpointStore(db)
    dlq_repo = DeadLetterRepository(db)
    sink = HotRedisSink(
        db=db,
        redis_client=redis_client,
        checkpoint_store=cp_store,
        dlq_repo=dlq_repo,
        logger=log,
        key_prefix=key_prefix,
        abandon_timeout_sec=abandon_timeout_sec,
        checkout_timeout_sec=checkout_timeout_sec,
        now_ms_fn=lambda: ref_now_ms,
        commit_checkpoints=False,
    )

    replayed = 0
    for doc in docs:
        rec = ChangeEventRecord(
            resume_token={"_rebuild": str(doc.get("event_id"))},
            cluster_time=None,
            full_document=doc,
        )
        sink.handle_change(rec)
        replayed += 1

    log_event(
        log,
        logging.INFO,
        "Completed Redis Online Store rebuild from MongoDB",
        events_replayed=replayed,
        lookback_hours=lookback_hours,
    )
    return replayed


def main(argv: Optional[list[str]] = None) -> int:
    import argparse
    import json
    import os
    import sys

    parser = argparse.ArgumentParser(description="Deterministic rebuild of Redis Online Feature Store from MongoDB")
    parser.add_argument("--lookback-hours", type=int, default=24)
    parser.add_argument("--prefix", default=os.getenv("REDIS_KEY_PREFIX", ""))
    parser.add_argument("--ingest-cutoff", type=datetime.fromisoformat)
    args = parser.parse_args(argv)
    if args.ingest_cutoff is not None and args.ingest_cutoff.tzinfo is None:
        parser.error("--ingest-cutoff requires an explicit timezone")

    settings = CdcSettings.from_env()
    logger = get_logger("redis-rebuild")
    mongo_client = MongoClient(settings.mongo_uri)
    redis_client = redis.Redis(host=settings.redis_host, port=settings.redis_port, decode_responses=True)
    try:
        replayed = rebuild_redis_from_mongo(
            db=mongo_client[settings.mongo_db],
            redis_client=redis_client,
            lookback_hours=args.lookback_hours,
            key_prefix=args.prefix,
            abandon_timeout_sec=settings.abandon_timeout_sec,
            checkout_timeout_sec=settings.checkout_timeout_sec,
            logger=logger,
            ingest_cutoff=args.ingest_cutoff,
        )
        print(json.dumps({"events_replayed": replayed, "lookback_hours": args.lookback_hours, "prefix": args.prefix,
                          "ingest_cutoff": args.ingest_cutoff.isoformat() if args.ingest_cutoff else None}))
        return 0
    finally:
        redis_client.close()
        mongo_client.close()


if __name__ == "__main__":
    import sys
    sys.exit(main())
