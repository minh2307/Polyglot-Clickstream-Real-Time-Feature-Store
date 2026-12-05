"""Publish inserts to Redpanda and checkpoint a majority-acknowledged Mongo resume token."""

from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
from time import monotonic

from broker import CONTROL_KEY, Publisher, Registry, create_topics
from contract import DLQ_TOPIC, PARTITIONS, TOPIC, envelope, epoch_ms

CHECKPOINT = "streaming-v2-bridge"
BATCH_SIZE = 250
READY = Path("/tmp/streaming-bridge-ready")


def deliver_changes(changes, publish, checkpoint):
    if changes:
        publish(changes)
        checkpoint(changes[-1]["_id"])


def initial_state(db, checkpoints):
    from pymongo import ReturnDocument

    saved = checkpoints.find_one({"_id": CHECKPOINT})
    if saved:
        return saved
    # Keep the initial oplog position stable across crashes before the first token.
    operation_time = db.command("hello")["$clusterTime"]["clusterTime"]
    floor = datetime.now(timezone.utc) - timedelta(minutes=5)
    if os.environ.get("STREAM_FIXTURES") == "1":
        floor = datetime.fromtimestamp(int(os.environ.get("STREAM_FIXTURE_FLOOR_MS", "0")) / 1000, timezone.utc)
    return checkpoints.find_one_and_update({"_id": CHECKPOINT}, {
        "$setOnInsert": {"operation_time": operation_time, "coverage_floor": floor},
    }, upsert=True, return_document=ReturnDocument.AFTER)


def main():
    from bson.json_util import dumps
    from pymongo import MongoClient
    from pymongo.read_concern import ReadConcern
    from pymongo.write_concern import WriteConcern

    READY.unlink(missing_ok=True)
    logging.basicConfig(level=logging.INFO)
    create_topics()
    registry = Registry()
    schema_id = registry.register()
    publisher = Publisher()
    client = MongoClient(os.environ["MONGO_URI"], tz_aware=True)
    db = client.get_default_database(default=os.environ.get("MONGO_DB", "clickstream_db"))
    events = db.events.with_options(read_concern=ReadConcern("majority"))
    checkpoints = db.cdc_checkpoints.with_options(write_concern=WriteConcern(w="majority", j=True))
    state = initial_state(db, checkpoints)

    def record(change):
        try:
            event = envelope(change.get("fullDocument") or {})
            return TOPIC, event["session_id"].encode(), registry.encode(event, schema_id), -1
        except (ValueError, TypeError, OverflowError) as error:
            raw = dumps({"reason": str(error), "change": change}).encode()
            return DLQ_TOPIC, dumps(change["_id"]).encode(), raw, -1

    def publish(changes):
        publisher.send(record(change) for change in changes)

    def checkpoint(token):
        checkpoints.update_one({"_id": CHECKPOINT}, {"$set": {"resume_token": token}})

    options = ({"resume_after": state["resume_token"]} if "resume_token" in state
               else {"start_at_operation_time": state["operation_time"]})
    with events.watch([{"$match": {"operationType": "insert"}}], max_await_time_ms=250, **options) as stream:
        if not state.get("bootstrapped"):
            earliest = state["coverage_floor"] - timedelta(seconds=3900)
            rows = events.find({"ingested_at": {"$gte": earliest}}).sort([("ingested_at", 1), ("_id", 1)])
            batch = []
            for document in rows:
                batch.append({"_id": document["_id"], "fullDocument": document})
                if len(batch) == BATCH_SIZE:
                    publish(batch)
                    batch.clear()
            if batch:
                publish(batch)
            marker = json.dumps({"coverage_floor": epoch_ms(state["coverage_floor"])}).encode()
            publisher.send((TOPIC, CONTROL_KEY, marker, p) for p in range(PARTITIONS))
            checkpoints.update_one({"_id": CHECKPOINT}, {"$set": {"bootstrapped": True}})
        READY.touch()
        logging.info("Streaming Mongo change stream is ready")
        while stream.alive:
            batch = []
            until = monotonic() + 0.025
            while len(batch) < BATCH_SIZE and (not batch or monotonic() < until):
                change = stream.try_next()
                if change is None:
                    break
                batch.append(change)
            deliver_changes(batch, publish, checkpoint)
    raise RuntimeError("Mongo change stream closed")


if __name__ == "__main__":
    main()
