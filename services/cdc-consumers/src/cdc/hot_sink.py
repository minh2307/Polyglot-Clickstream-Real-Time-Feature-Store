"""Hot Path sink updating Redis Online Features & Cart State via atomic 3-phase Lua script."""

from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
import logging
from pathlib import Path
import time
from typing import Any, Callable, Optional
from bson import Decimal128
from pymongo.database import Database
import redis
from redis.exceptions import RedisError, ResponseError
from .change_stream_runner import ChangeEventRecord
from .checkpoints import CheckpointStore, DeadLetterRepository
from .logging_utils import log_event
from .tracing import event_trace

LUA_SCRIPT_PATH = Path(__file__).parent / "lua" / "process_event.lua"
ONLINE_REPLAY_HORIZON_SEC = 259_200  # 72 hours per [P0-04]


def to_minor_units(raw_amount: Any) -> int:
    """Converts Decimal128/Decimal/int/str into scale-2 integer minor units without float drift."""
    if isinstance(raw_amount, Decimal128):
        dec = raw_amount.to_decimal()
    elif isinstance(raw_amount, Decimal):
        dec = raw_amount
    elif isinstance(raw_amount, (int, str)):
        dec = Decimal(str(raw_amount))
    else:
        raise ValueError(f"Unsupported monetary value type: {type(raw_amount)}")
    scaled = (dec * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(scaled)


def to_epoch_ms(raw_dt: Any) -> int:
    if isinstance(raw_dt, datetime):
        dt = raw_dt.replace(tzinfo=timezone.utc) if raw_dt.tzinfo is None else raw_dt.astimezone(timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(raw_dt, str):
        dt = datetime.fromisoformat(raw_dt.replace("Z", "+00:00")).astimezone(timezone.utc)
        return int(dt.timestamp() * 1000)
    raise ValueError(f"Invalid datetime value: {raw_dt}")


class HotRedisSink:
    """Executes Redis Lua feature updates, commits checkpoints, and handles OOM/DLQ backpressure."""

    def __init__(
        self,
        db: Database,
        redis_client: redis.Redis,
        checkpoint_store: CheckpointStore,
        dlq_repo: DeadLetterRepository,
        logger: logging.Logger,
        consumer_name: str = "cdc-hot-consumer",
        key_prefix: str = "",
        abandon_timeout_sec: int = 1800,
        checkout_timeout_sec: int = 900,
        replay_horizon_sec: int = ONLINE_REPLAY_HORIZON_SEC,
        batch_checkpoint_size: int = 50,
        commit_checkpoints: bool = True,
        max_retries: int = 5,
        retry_base_sec: float = 0.5,
        now_ms_fn: Optional[Callable[[], int]] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._db = db
        self._redis = redis_client
        self._checkpoint_store = checkpoint_store
        self._dlq_repo = dlq_repo
        self._logger = logger
        self._consumer_name = consumer_name
        self._key_prefix = key_prefix
        self._abandon_timeout_ms = abandon_timeout_sec * 1000
        self._checkout_timeout_ms = checkout_timeout_sec * 1000
        self._replay_horizon_sec = replay_horizon_sec
        self._batch_checkpoint_size = batch_checkpoint_size
        self._commit_checkpoints = commit_checkpoints
        self._max_retries = max_retries
        self._retry_base_sec = retry_base_sec
        self._now_ms_fn = now_ms_fn or (lambda: int(time.time() * 1000))
        self._sleep_fn = sleep_fn

        lua_source = LUA_SCRIPT_PATH.read_text(encoding="utf-8")
        self._script = self._redis.register_script(lua_source)

        self._last_record: Optional[ChangeEventRecord] = None
        self._uncommitted_count = 0

    def handle_change(self, record: ChangeEventRecord) -> None:
        doc = record.full_document
        event_id = doc.get("event_id")
        try:
            lua_payload = self._build_lua_payload(doc)
        except Exception as exc:
            self._send_to_dlq(doc, type(exc).__name__, str(exc), 1)
            self._last_record = record
            self._uncommitted_count += 1
            if self._uncommitted_count >= self._batch_checkpoint_size:
                self.flush()
            return

        processed_key = f"{self._key_prefix}processed:hot:{event_id}"
        serialized_arg = json.dumps(lua_payload, ensure_ascii=False, separators=(",", ":"))

        attempts = 0
        while True:
            attempts += 1
            try:
                res = self._script(keys=[processed_key], args=[serialized_arg])
                if res == 2:
                    log_event(
                        self._logger,
                        logging.INFO,
                        "Skipped 1h online window for late-arriving event",
                        consumer=self._consumer_name,
                        trace_id=event_trace(doc),
                    )
                break
            except ResponseError as exc:
                err_msg = str(exc)
                # OOM under noeviction MUST exert natural backpressure without advancing checkpoint!
                if "OOM" in err_msg.upper():
                    log_event(
                        self._logger,
                        logging.CRITICAL,
                        "Redis OOM under noeviction; halting checkpoint progression",
                        consumer=self._consumer_name,
                        trace_id=event_trace(doc),
                    )
                    raise
                if "INVALID_LUA_INPUT" in err_msg:
                    self._send_to_dlq(doc, "LuaValidationError", err_msg, attempts)
                    break
                if attempts >= self._max_retries:
                    self._send_to_dlq(doc, "RedisResponseError", err_msg, attempts)
                    break
                self._sleep_fn(self._retry_base_sec * (2 ** (attempts - 1)))
            except RedisError as exc:
                if attempts >= self._max_retries:
                    self._send_to_dlq(doc, type(exc).__name__, str(exc), attempts)
                    break
                self._sleep_fn(self._retry_base_sec * (2 ** (attempts - 1)))

        self._last_record = record
        self._uncommitted_count += 1
        if self._uncommitted_count >= self._batch_checkpoint_size:
            self.flush()

    def maybe_flush(self) -> None:
        if self._uncommitted_count > 0:
            self.flush()

    def handle_batch(self, records: list[ChangeEventRecord]) -> None:
        if not records:
            return
        try:
            payloads = [json.dumps(self._build_lua_payload(record.full_document), ensure_ascii=False,
                                   separators=(",", ":")) for record in records]
        except Exception:
            # Keep the existing poison-event/DLQ path and ordered checkpoint boundary.
            for record in records:
                self.handle_change(record)
            self.flush()
            return
        try:
            with self._redis.pipeline(transaction=False) as pipe:
                for record, payload in zip(records, payloads):
                    self._script(keys=[f"{self._key_prefix}processed:hot:{record.full_document['event_id']}"],
                                 args=[payload], client=pipe)
                results = pipe.execute(raise_on_error=False)
            if len(results) != len(records):
                raise RuntimeError("Redis pipeline returned an incomplete batch")
            if any(isinstance(result, RedisError) for result in results):
                raise next(result for result in results if isinstance(result, RedisError))
        except RedisError:
            # A partial pipeline is replayable: Lua dedup keeps acknowledged events idempotent.
            for record in records:
                self.handle_change(record)
            self.flush()
            return
        self._last_record = records[-1]
        self._uncommitted_count += len(records)
        for record, result in zip(records, results):
            if result == 2:
                log_event(self._logger, logging.INFO, "Skipped 1h online window for late-arriving event",
                          consumer=self._consumer_name, trace_id=event_trace(record.full_document))
        self.flush()

    def flush(self) -> None:
        if not self._commit_checkpoints:
            self._uncommitted_count = 0
            return
        if self._last_record is not None and self._uncommitted_count > 0:
            self._checkpoint_store.save_checkpoint(
                consumer_name=self._consumer_name,
                resume_token=self._last_record.resume_token,
                last_event_id=self._last_record.full_document.get("event_id"),
                events_delta=self._uncommitted_count,
                cluster_time=self._last_record.cluster_time,
            )
            self._uncommitted_count = 0

    def _build_lua_payload(self, doc: dict[str, Any]) -> dict[str, Any]:
        payload = doc.get("payload") or {}
        context = doc.get("context") or {}
        device = context.get("device") or {}
        utm = context.get("utm") or {}

        event_type = doc["event_type"]
        lua_ev: dict[str, Any] = {
            "key_prefix": self._key_prefix,
            "event_id": doc["event_id"],
            "trace_id": event_trace(doc),
            "ingested_ms": to_epoch_ms(doc.get("ingested_at") or doc["event_timestamp"]),
            "observe_live": self._commit_checkpoints,
            "event_type": event_type,
            "user_id": doc["user_id"],
            "session_id": doc["session_id"],
            "event_ts_ms": to_epoch_ms(doc["event_timestamp"]),
            "now_ms": self._now_ms_fn(),
            "abandon_timeout_ms": self._abandon_timeout_ms,
            "checkout_timeout_ms": self._checkout_timeout_ms,
            "replay_horizon_sec": self._replay_horizon_sec,
            "device_type": device.get("type"),
            "utm_source": utm.get("source"),
        }

        if event_type == "product_view":
            lua_ev["product_id"] = payload["product_id"]
        elif event_type == "add_to_cart":
            lua_ev["product_id"] = payload["product_id"]
            lua_ev["quantity"] = int(payload["quantity"])
            lua_ev["unit_price_minor"] = to_minor_units(payload["unit_price"])
        elif event_type == "remove_from_cart":
            lua_ev["product_id"] = payload["product_id"]
            lua_ev["quantity"] = int(payload["quantity"])
        elif event_type in ("checkout_started", "checkout_completed"):
            lua_ev["items"] = [
                {"product_id": str(item["product_id"])}
                for item in payload.get("items", [])
                if isinstance(item, dict) and item.get("product_id")
            ]
        elif event_type == "cart_abandon":
            lua_ev["cart_cycle"] = int(payload.get("cart_cycle", 1))

        return lua_ev

    def _send_to_dlq(self, doc: dict[str, Any], err_type: str, err_msg: str, retries: int) -> None:
        event_id = doc.get("event_id") if isinstance(doc, dict) else None
        self._dlq_repo.record_failure(
            consumer_name=self._consumer_name,
            event_id=event_id,
            raw_document=doc,
            error_type=err_type,
            error_message=err_msg,
            retry_count=retries,
        )
        log_event(
            self._logger,
            logging.ERROR,
            "Routed hot-consumer poison event to DLQ",
            consumer=self._consumer_name,
            trace_id=event_trace(doc),
            error_type=err_type,
        )
