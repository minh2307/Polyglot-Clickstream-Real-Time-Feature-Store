"""Cold Path sink writing durable JSONL Bronze partitions and contiguous archive watermarks."""

from datetime import datetime, timezone
import hashlib
import logging
import os
from pathlib import Path
import time
from typing import Any, Callable, Optional
from pymongo.database import Database
from .change_stream_runner import ChangeEventRecord
from .checkpoints import CheckpointStore, DeadLetterRepository
from .logging_utils import log_event
from .serialization import serialize_bronze_record, to_utc_iso


def compute_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


class BronzeArchiveSink:
    """Buffers insert events and flushes fsynced JSONL + contiguous watermark + checkpoint."""

    def __init__(
        self,
        db: Database,
        bronze_dir: str | Path,
        checkpoint_store: CheckpointStore,
        dlq_repo: DeadLetterRepository,
        logger: logging.Logger,
        consumer_name: str = "cdc-cold-consumer",
        batch_max_events: int = 500,
        flush_interval_sec: float = 5.0,
        max_retries: int = 5,
        retry_base_sec: float = 0.5,
        sleep_fn: Callable[[float], None] = time.sleep,
        post_watermark_hook: Optional[Callable[[int], None]] = None,
    ) -> None:
        self._db = db
        self._watermarks = db["bronze_archive_watermarks"]
        self._bronze_dir = Path(bronze_dir)
        self._bronze_dir.mkdir(parents=True, exist_ok=True)
        self._checkpoint_store = checkpoint_store
        self._dlq_repo = dlq_repo
        self._logger = logger
        self._consumer_name = consumer_name
        self._batch_max_events = batch_max_events
        self._flush_interval_sec = flush_interval_sec
        self._max_retries = max_retries
        self._retry_base_sec = retry_base_sec
        self._sleep_fn = sleep_fn
        self._post_watermark_hook = post_watermark_hook

        self._buffer: list[ChangeEventRecord] = []
        self._last_flush_mono = time.monotonic()
        latest = self._watermarks.find_one({"archive_status": "COMMITTED"}, sort=[("batch_seq", -1)]) or {}
        self._next_seq = int(latest.get("batch_seq", 0)) + 1
        self._prev_end_cluster_time = latest.get("end_cluster_time")
        self._archived_token = latest.get("resume_token")
        if self._archived_token is not None:
            checkpoint = db["cdc_checkpoints"].find_one({"_id": self._consumer_name}) or {}
            if (checkpoint.get("archive_batch_seq", 0) < latest["batch_seq"]
                    and (not checkpoint or checkpoint["updated_at"] <= latest["archived_at"])):
                path = Path(latest["file_path"])
                if not path.is_file() or compute_sha256(path) != latest["sha256"]:
                    raise IOError("Cannot resume a committed Bronze watermark with a corrupt archive")
                self._checkpoint_store.save_checkpoint(
                    consumer_name=self._consumer_name, resume_token=self._archived_token,
                    last_event_id=latest["resume_event_id"], events_delta=latest["event_count"],
                    cluster_time=latest["resume_cluster_time"], archive_batch_seq=latest["batch_seq"],
                )

    def handle_change(self, record: ChangeEventRecord) -> None:
        if record.resume_token == self._archived_token or (
            self._buffer and self._buffer[-1].resume_token == record.resume_token
        ):
            return
        self._buffer.append(record)
        if len(self._buffer) >= self._batch_max_events:
            self.flush()

    def maybe_flush(self) -> None:
        if self._buffer and (time.monotonic() - self._last_flush_mono) >= self._flush_interval_sec:
            self.flush()

    def flush(self) -> None:
        if not self._buffer:
            return

        # Split buffered events into contiguous runs sharing the same UTC ingest_date
        runs: list[tuple[str, list[ChangeEventRecord]]] = []
        for rec in self._buffer:
            ingest_date = self._extract_ingest_date(rec.full_document)
            if runs and runs[-1][0] == ingest_date:
                runs[-1][1].append(rec)
            else:
                runs.append((ingest_date, [rec]))

        for ingest_date, records in runs:
            self._flush_single_run(ingest_date, records)

        self._buffer.clear()
        self._last_flush_mono = time.monotonic()

    def _flush_single_run(self, ingest_date: str, records: list[ChangeEventRecord]) -> None:
        batch_seq = self._next_seq
        prev_seq = batch_seq - 1
        prev_end_ct = self._prev_end_cluster_time

        serialized_lines: list[str] = []
        valid_records: list[ChangeEventRecord] = []
        last_record = records[-1]

        for rec in records:
            line = self._serialize_with_retry_or_dlq(rec, batch_seq)
            if line is not None:
                serialized_lines.append(line)
                valid_records.append(rec)

        if not valid_records:
            # All records in run went to DLQ; advance checkpoint so stream does not stall on poison events
            self._checkpoint_store.save_checkpoint(
                consumer_name=self._consumer_name,
                resume_token=last_record.resume_token,
                last_event_id=last_record.full_document.get("event_id"),
                events_delta=0,
                cluster_time=last_record.cluster_time,
            )
            return

        epoch_ms = int(time.time() * 1000)
        partition_dir = self._bronze_dir / f"ingest_date={ingest_date}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        final_path = partition_dir / f"events_{epoch_ms}_{batch_seq:06d}.jsonl"
        tmp_path = partition_dir / f".events_{epoch_ms}_{batch_seq:06d}.jsonl.tmp"

        def write_and_verify() -> str:
            with tmp_path.open("w", encoding="utf-8") as fh:
                for line in serialized_lines:
                    fh.write(line)
                    fh.write("\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, final_path)

            # fsync directory entry for crash durability
            dir_fd = os.open(str(partition_dir), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)

            if not final_path.exists():
                raise IOError(f"Bronze file missing after replace: {final_path}")
            with final_path.open("r", encoding="utf-8") as verify_fh:
                actual_lines = sum(1 for _ in verify_fh)
            if actual_lines != len(valid_records):
                raise IOError(
                    f"Bronze verification failed: expected {len(valid_records)} lines, got {actual_lines}"
                )
            return compute_sha256(final_path)

        sha256_hex = self._with_retry("write_bronze_jsonl", write_and_verify)

        ingested_times = [self._coerce_utc_datetime(r.full_document.get("ingested_at")) for r in valid_records]
        min_ingested = min(ingested_times)
        max_ingested = max(ingested_times)
        start_ct = valid_records[0].cluster_time
        end_ct = valid_records[-1].cluster_time

        watermark_doc = {
            "_id": f"bronze_{ingest_date}_{batch_seq:06d}",
            "batch_seq": batch_seq,
            "prev_batch_seq": prev_seq,
            "start_cluster_time": start_ct,
            "end_cluster_time": end_ct,
            "prev_end_cluster_time": prev_end_ct,
            "ingest_date": ingest_date,
            "min_ingested_at": min_ingested,
            "max_ingested_at": max_ingested,
            "event_count": len(valid_records),
            "resume_token": last_record.resume_token,
            "resume_event_id": valid_records[-1].full_document.get("event_id"),
            "resume_cluster_time": last_record.cluster_time,
            "file_path": str(final_path),
            "sha256": sha256_hex,
            "archive_status": "COMMITTED",
            "archived_at": datetime.now(timezone.utc),
            "retention_marked": False,
        }

        self._with_retry("insert_bronze_watermark", lambda: self._watermarks.insert_one(watermark_doc))

        if self._post_watermark_hook is not None:
            self._post_watermark_hook(batch_seq)

        last_valid = valid_records[-1]
        self._with_retry(
            "save_cold_checkpoint",
            lambda: self._checkpoint_store.save_checkpoint(
                consumer_name=self._consumer_name,
                resume_token=last_record.resume_token,
                last_event_id=last_valid.full_document.get("event_id"),
                events_delta=len(valid_records),
                cluster_time=last_record.cluster_time,
                archive_batch_seq=batch_seq,
            ),
        )

        self._archived_token = last_record.resume_token
        self._next_seq = batch_seq + 1
        self._prev_end_cluster_time = end_ct

        lag_ms = max(
            0,
            int((datetime.now(timezone.utc) - max_ingested).total_seconds() * 1000),
        )
        log_event(
            self._logger,
            logging.INFO,
            "Committed Bronze archive batch",
            consumer=self._consumer_name,
            batch_seq=batch_seq,
            event_count=len(valid_records),
            file_path=str(final_path),
            lag_ms=lag_ms,
        )

    def _serialize_with_retry_or_dlq(self, rec: ChangeEventRecord, batch_seq: int) -> Optional[str]:
        attempts = 0
        last_err: Optional[Exception] = None
        while attempts < self._max_retries:
            attempts += 1
            try:
                return serialize_bronze_record(
                    full_document=rec.full_document,
                    cluster_time=rec.cluster_time,
                    batch_seq=batch_seq,
                    consumer_name=self._consumer_name,
                )
            except Exception as exc:
                last_err = exc
                if attempts < self._max_retries:
                    self._sleep_fn(self._retry_base_sec * (2 ** (attempts - 1)))

        event_id = rec.full_document.get("event_id") if isinstance(rec.full_document, dict) else None
        self._dlq_repo.record_failure(
            consumer_name=self._consumer_name,
            event_id=event_id,
            raw_document=rec.full_document,
            error_type=type(last_err).__name__ if last_err else "SerializationError",
            error_message=str(last_err),
            retry_count=attempts,
        )
        log_event(
            self._logger,
            logging.ERROR,
            "Routed poison event to DLQ after max retries",
            consumer=self._consumer_name,
            event_id=event_id,
            retry_count=attempts,
            error=str(last_err),
        )
        return None

    def _with_retry(self, op_name: str, fn: Callable[[], Any]) -> Any:
        attempts = 0
        while True:
            attempts += 1
            try:
                return fn()
            except Exception as exc:
                if attempts >= self._max_retries:
                    log_event(
                        self._logger,
                        logging.ERROR,
                        "Operation failed after max retries",
                        consumer=self._consumer_name,
                        operation=op_name,
                        retry_count=attempts,
                        error=str(exc),
                    )
                    raise
                delay = self._retry_base_sec * (2 ** (attempts - 1))
                self._sleep_fn(delay)

    @staticmethod
    def _coerce_utc_datetime(raw: Any) -> datetime:
        if isinstance(raw, datetime):
            return raw.replace(tzinfo=timezone.utc) if raw.tzinfo is None else raw.astimezone(timezone.utc)
        if isinstance(raw, str):
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc)
        return datetime.now(timezone.utc)

    @classmethod
    def _extract_ingest_date(cls, doc: dict[str, Any]) -> str:
        dt = cls._coerce_utc_datetime(doc.get("ingested_at"))
        return to_utc_iso(dt)[:10]
