"""Reusable MongoDB Change Stream runner with resume tokens, Oplog error detection, and graceful stop."""

from dataclasses import dataclass
from hashlib import sha256
import logging
import time
from typing import Any, Callable, Optional, Protocol
from bson.json_util import dumps
from pymongo.database import Database
from pymongo.errors import OperationFailure, PyMongoError
from .checkpoints import CheckpointStore
from .logging_utils import log_event


class ChangeStreamHistoryLostError(RuntimeError):
    """Raised when MongoDB oplog has rolled past the stored resume token."""


@dataclass
class ChangeEventRecord:
    resume_token: dict[str, Any]
    cluster_time: Any
    full_document: dict[str, Any]


class ChangeSink(Protocol):
    def handle_change(self, record: ChangeEventRecord) -> None:
        ...

    def maybe_flush(self) -> None:
        ...

    def flush(self) -> None:
        ...


def is_history_lost_error(exc: OperationFailure) -> bool:
    code = getattr(exc, "code", None)
    details = exc.details if isinstance(getattr(exc, "details", None), dict) else {}
    code_name = details.get("codeName", "")
    return code == 280 or "ChangeStreamHistoryLost" in code_name or "ChangeStreamHistoryLost" in str(exc)


class ChangeStreamRunner:
    """Reads insert events from events collection via MongoDB Change Streams."""

    def __init__(
        self,
        db: Database,
        consumer_name: str,
        checkpoint_store: CheckpointStore,
        sink: ChangeSink,
        logger: logging.Logger,
        await_timeout_ms: int = 100,
        batch_size: int = 250,
    ) -> None:
        if batch_size < 1:
            raise ValueError("Change Stream batch size must be positive")
        self._db = db
        self._consumer_name = consumer_name
        self._checkpoint_store = checkpoint_store
        self._sink = sink
        self._logger = logger
        self._await_timeout_ms = await_timeout_ms
        self._batch_size = batch_size

    def run(
        self,
        stop_check: Optional[Callable[[], bool]] = None,
        max_events: Optional[int] = None,
        max_runtime_sec: Optional[float] = None,
        idle_exit_sec: Optional[float] = None,
    ) -> int:
        resume_token = self._checkpoint_store.load_resume_token(self._consumer_name)
        pipeline = [{"$match": {"operationType": "insert"}}]
        watch_kwargs: dict[str, Any] = {
            "full_document": "updateLookup",
            "max_await_time_ms": self._await_timeout_ms,
            "batch_size": self._batch_size,
        }
        if resume_token is not None:
            watch_kwargs["resume_after"] = resume_token
            log_event(
                self._logger,
                logging.INFO,
                "Resuming Change Stream from checkpoint",
                consumer=self._consumer_name,
                resume_token_sha256=sha256(dumps(resume_token, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
            )
        else:
            log_event(
                self._logger,
                logging.INFO,
                "Starting Change Stream from current cluster time",
                consumer=self._consumer_name,
            )

        processed = 0
        start_mono = time.monotonic()
        last_activity_mono = start_mono

        try:
            with self._db["events"].watch(pipeline, **watch_kwargs) as stream:
                while stream.alive:
                    if stop_check is not None and stop_check():
                        break
                    if max_runtime_sec is not None and (time.monotonic() - start_mono) >= max_runtime_sec:
                        break
                    if max_events is not None and processed >= max_events:
                        break

                    records = []
                    limit = min(self._batch_size, max_events - processed) if max_events is not None else self._batch_size
                    # Bound accumulation even when a busy stream never returns an empty poll.
                    deadline = time.monotonic() + 0.025
                    if max_runtime_sec is not None:
                        deadline = min(deadline, start_mono + max_runtime_sec)
                    while len(records) < limit and (stop_check is None or not stop_check()):
                        change = stream.try_next()
                        if change is None:
                            break
                        full_doc = change.get("fullDocument")
                        if full_doc is not None:
                            records.append(ChangeEventRecord(change["_id"], change.get("clusterTime"), full_doc))
                        if time.monotonic() >= deadline:
                            break
                    if records:
                        handle_batch = getattr(self._sink, "handle_batch", None)
                        if handle_batch is not None:
                            handle_batch(records)
                        else:
                            for record in records:
                                self._sink.handle_change(record)
                        processed += len(records)
                        last_activity_mono = time.monotonic()
                    self._sink.maybe_flush()
                    if idle_exit_sec is not None and (time.monotonic() - last_activity_mono) >= idle_exit_sec:
                        break
        except OperationFailure as exc:
            if is_history_lost_error(exc):
                log_event(
                    self._logger,
                    logging.CRITICAL,
                    "Oplog window expired (ChangeStreamHistoryLost); manual/script backfill required",
                    consumer=self._consumer_name,
                    error=str(exc),
                )
                raise ChangeStreamHistoryLostError(str(exc)) from exc
            raise
        except PyMongoError as exc:
            log_event(
                self._logger,
                logging.ERROR,
                "PyMongo error in Change Stream loop",
                consumer=self._consumer_name,
                error=str(exc),
            )
            raise
        finally:
            self._sink.flush()

        return processed
