"""Bronze-First Retention Gate enforcing contiguous watermarks and crash-safe two-phase TTL."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path
from typing import Any, Callable, Optional
from pymongo import MongoClient, UpdateOne
from pymongo.database import Database
from .bronze_sink import compute_sha256
from .config import CdcSettings
from .logging_utils import get_logger, log_event


@dataclass(frozen=True)
class RetentionGateResult:
    contiguous_batches_marked: int
    gap_detected: bool
    gap_at_seq: Optional[int]
    safe_exclusive_cutoff: Optional[datetime]
    events_marked: int
    last_contiguous_seq: int


class RetentionGateService:
    """Verifies archive continuity and sets expires_at strictly after durable Bronze confirmation."""

    def __init__(
        self,
        db: Database,
        logger: Optional[logging.Logger] = None,
        verify_checksum: bool = True,
        chunk_size: int = 5000,
        post_phase_a_hook: Optional[Callable[[], None]] = None,
    ) -> None:
        self._db = db
        self._events = db["events"]
        self._watermarks = db["bronze_archive_watermarks"]
        self._state = db["retention_gate_state"]
        self._logger = logger or get_logger("retention-gate")
        self._verify_checksum = verify_checksum
        self._chunk_size = chunk_size
        self._post_phase_a_hook = post_phase_a_hook

    def run_once(self, retention_days: int = 30) -> RetentionGateResult:
        state = self._state.find_one({"_id": "default"}) or {
            "_id": "default",
            "last_contiguous_seq": 0,
            "last_contiguous_end_cluster_time": None,
            "last_safe_cutoff_ingested_at": None,
        }

        last_seq = int(state.get("last_contiguous_seq", 0))
        expected_seq = last_seq + 1
        expected_prev_ct = state.get("last_contiguous_end_cluster_time")

        pending_batches = list(
            self._watermarks.find({"batch_seq": {"$gt": last_seq}}).sort("batch_seq", 1)
        )

        contiguous: list[dict[str, Any]] = []
        gap_detected = False
        gap_at_seq: Optional[int] = None

        for idx, batch in enumerate(pending_batches):
            seq = int(batch["batch_seq"])
            if seq != expected_seq:
                gap_detected = True
                gap_at_seq = expected_seq
                log_event(
                    self._logger,
                    logging.CRITICAL,
                    "Bronze watermark sequence gap detected; halting retention cutoff",
                    expected_seq=expected_seq,
                    observed_seq=seq,
                )
                break

            if batch.get("prev_end_cluster_time") != expected_prev_ct:
                gap_detected = True
                gap_at_seq = seq
                log_event(
                    self._logger,
                    logging.CRITICAL,
                    "Bronze watermark cluster_time chain mismatch; halting retention cutoff",
                    batch_seq=seq,
                )
                break

            if batch.get("archive_status") != "COMMITTED":
                gap_detected = True
                gap_at_seq = seq
                log_event(
                    self._logger,
                    logging.CRITICAL,
                    "Bronze batch archive_status is not COMMITTED; halting retention cutoff",
                    batch_seq=seq,
                    status=batch.get("archive_status"),
                )
                break

            if not self._verify_bronze_file(batch):
                gap_detected = True
                gap_at_seq = seq
                log_event(
                    self._logger,
                    logging.CRITICAL,
                    "Bronze file missing or sha256 verification failed; halting retention cutoff",
                    batch_seq=seq,
                    file_path=batch.get("file_path"),
                )
                break

            contiguous.append(batch)
            expected_seq += 1
            expected_prev_ct = batch.get("end_cluster_time")

        if not contiguous:
            return RetentionGateResult(
                contiguous_batches_marked=0,
                gap_detected=gap_detected,
                gap_at_seq=gap_at_seq,
                safe_exclusive_cutoff=state.get("last_safe_cutoff_ingested_at"),
                events_marked=0,
                last_contiguous_seq=last_seq,
            )

        last_batch = contiguous[-1]
        b_next = pending_batches[len(contiguous)] if len(contiguous) < len(pending_batches) else None
        last_max_ingested = self._coerce_utc(last_batch["max_ingested_at"])

        # Strict boundary safety: only allow <= if NO gap occurred, B_next is immediate seq+1, and min_ingested_at > last_max_ingested
        if (
            not gap_detected
            and b_next is not None
            and int(b_next["batch_seq"]) == int(last_batch["batch_seq"]) + 1
            and self._coerce_utc(b_next["min_ingested_at"]) > last_max_ingested
        ):
            query_cutoff = last_max_ingested
            filter_op = "$lte"
        else:
            query_cutoff = last_max_ingested
            filter_op = "$lt"

        # Phase A: Mark eligible unarchived-TTL-free events in bounded chunks (crash-safe & idempotent)
        events_marked = 0
        now_utc = datetime.now(timezone.utc)
        while True:
            docs = list(
                self._events.find(
                    {
                        "ingested_at": {filter_op: query_cutoff},
                        "expires_at": {"$exists": False},
                    },
                    {"_id": 1, "ingested_at": 1},
                ).limit(self._chunk_size)
            )
            if not docs:
                break

            ops = []
            for doc in docs:
                ingested_dt = self._coerce_utc(doc["ingested_at"])
                expires_dt = ingested_dt + timedelta(days=retention_days)
                if expires_dt < now_utc:
                    expires_dt = now_utc + timedelta(seconds=60)
                ops.append(UpdateOne({"_id": doc["_id"], "expires_at": {"$exists": False}}, {"$set": {"expires_at": expires_dt}}))

            res = self._events.bulk_write(ops, ordered=False)
            events_marked += res.modified_count

        if self._post_phase_a_hook is not None:
            self._post_phase_a_hook()

        # Phase B: Mark batches retention_marked=true and advance contiguous gate state
        batch_ids = [b["_id"] for b in contiguous]
        self._watermarks.update_many(
            {"_id": {"$in": batch_ids}},
            {"$set": {"retention_marked": True, "retention_marked_at": datetime.now(timezone.utc)}},
        )
        self._state.update_one(
            {"_id": "default"},
            {
                "$set": {
                    "last_contiguous_seq": int(last_batch["batch_seq"]),
                    "last_contiguous_end_cluster_time": last_batch.get("end_cluster_time"),
                    "last_safe_cutoff_ingested_at": query_cutoff,
                    "gap_detected": gap_detected,
                    "gap_at_seq": gap_at_seq,
                    "updated_at": datetime.now(timezone.utc),
                }
            },
            upsert=True,
        )

        log_event(
            self._logger,
            logging.INFO,
            "Retention Gate phase completed",
            batches_marked=len(contiguous),
            events_marked=events_marked,
            last_contiguous_seq=int(last_batch["batch_seq"]),
            gap_detected=gap_detected,
        )
        return RetentionGateResult(
            contiguous_batches_marked=len(contiguous),
            gap_detected=gap_detected,
            gap_at_seq=gap_at_seq,
            safe_exclusive_cutoff=query_cutoff,
            events_marked=events_marked,
            last_contiguous_seq=int(last_batch["batch_seq"]),
        )

    def _verify_bronze_file(self, batch: dict[str, Any]) -> bool:
        file_path_str = batch.get("file_path")
        if not file_path_str:
            return False
        path = Path(file_path_str)
        if not path.is_file():
            return False
        if not self._verify_checksum:
            return True
        expected_sha = batch.get("sha256")
        if not expected_sha:
            return False
        return compute_sha256(path) == expected_sha

    @staticmethod
    def _coerce_utc(dt: datetime) -> datetime:
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def main() -> None:
    settings = CdcSettings.from_env()
    logger = get_logger("retention-gate")
    client = MongoClient(settings.mongo_uri)
    try:
        service = RetentionGateService(client[settings.mongo_db], logger=logger)
        result = service.run_once(retention_days=settings.retention_days)
        log_event(
            logger,
            logging.INFO,
            "Retention Gate finished",
            batches_marked=result.contiguous_batches_marked,
            events_marked=result.events_marked,
            gap_detected=result.gap_detected,
            gap_at_seq=result.gap_at_seq,
        )
    finally:
        client.close()


if __name__ == "__main__":
    main()
