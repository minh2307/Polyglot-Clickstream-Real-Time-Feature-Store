"""MongoDB checkpoint and dead-letter queue persistence helpers."""

from datetime import datetime, timezone
from typing import Any, Optional
from pymongo import ReturnDocument
from pymongo.database import Database
from .serialization import bson_to_json_safe


class CheckpointStore:
    """Persists independent Change Stream resume tokens per consumer."""

    def __init__(self, db: Database) -> None:
        self._col = db["cdc_checkpoints"]

    def load_resume_token(self, consumer_name: str) -> Optional[dict[str, Any]]:
        doc = self._col.find_one({"_id": consumer_name})
        if doc is None:
            return None
        return doc.get("resume_token")

    def save_checkpoint(
        self,
        consumer_name: str,
        resume_token: dict[str, Any],
        last_event_id: Optional[str],
        events_delta: int,
        cluster_time: Any = None,
        archive_batch_seq: int | None = None,
    ) -> None:
        now = datetime.now(timezone.utc)
        archive = {"archive_batch_seq": archive_batch_seq} if archive_batch_seq is not None else {}
        self._col.find_one_and_update(
            {"_id": consumer_name},
            {
                "$set": {
                    "resume_token": resume_token,
                    "last_event_id": last_event_id,
                    "last_cluster_time": cluster_time,
                    "updated_at": now,
                    **archive,
                },
                "$inc": {"events_processed": events_delta},
            },
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )


class DeadLetterRepository:
    """Routes permanently failing or poison change events to dead_letter_events."""

    def __init__(self, db: Database) -> None:
        self._col = db["dead_letter_events"]

    def record_failure(
        self,
        consumer_name: str,
        event_id: Optional[str],
        raw_document: dict[str, Any],
        error_type: str,
        error_message: str,
        retry_count: int,
    ) -> Any:
        doc = {
            "consumer_name": consumer_name,
            "event_id": event_id,
            "raw_document": bson_to_json_safe(raw_document, fallback_repr=True),
            "error_type": error_type,
            "error_message": str(error_message)[:2000],
            "retry_count": retry_count,
            "status": "PENDING_REPLAY",
            "failed_at": datetime.now(timezone.utc),
        }
        return self._col.insert_one(doc).inserted_id

    def find_pending(self, consumer_name: Optional[str] = None, limit: int = 500) -> list[dict[str, Any]]:
        query: dict[str, Any] = {"status": "PENDING_REPLAY"}
        if consumer_name:
            query["consumer_name"] = consumer_name
        return list(self._col.find(query).sort("failed_at", 1).limit(limit))

    def mark_replayed(self, dlq_id: Any) -> None:
        self._col.update_one(
            {"_id": dlq_id},
            {"$set": {"status": "REPLAYED", "replayed_at": datetime.now(timezone.utc)}},
        )
