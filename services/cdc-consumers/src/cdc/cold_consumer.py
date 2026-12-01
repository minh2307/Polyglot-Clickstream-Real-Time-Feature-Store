"""Entrypoint for cdc-cold-consumer: MongoDB Change Streams -> Bronze JSONL + Watermarks."""

import logging
import os
import signal
import threading
from pymongo import MongoClient
from .bronze_sink import BronzeArchiveSink
from .change_stream_runner import ChangeStreamRunner
from .checkpoints import CheckpointStore, DeadLetterRepository
from .config import CdcSettings
from .logging_utils import get_logger, log_event


def main() -> None:
    settings = CdcSettings.from_env()
    logger = get_logger("cdc-cold-consumer")
    stop_event = threading.Event()

    def handle_signal(signum: int, _frame: object) -> None:
        log_event(logger, logging.INFO, "Received shutdown signal", signal=signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    max_events_env = os.getenv("CDC_MAX_EVENTS")
    max_runtime_env = os.getenv("CDC_MAX_RUNTIME_SEC")
    idle_exit_env = os.getenv("CDC_IDLE_EXIT_SEC")

    client = MongoClient(settings.mongo_uri)
    try:
        db = client[settings.mongo_db]
        cp_store = CheckpointStore(db)
        dlq_repo = DeadLetterRepository(db)
        sink = BronzeArchiveSink(
            db=db,
            bronze_dir=settings.bronze_dir,
            checkpoint_store=cp_store,
            dlq_repo=dlq_repo,
            logger=logger,
            batch_max_events=settings.cold_batch_max_events,
            flush_interval_sec=settings.cold_flush_interval_sec,
            max_retries=settings.max_retries,
            retry_base_sec=settings.retry_base_sec,
        )
        runner = ChangeStreamRunner(
            db=db,
            consumer_name="cdc-cold-consumer",
            checkpoint_store=cp_store,
            sink=sink,
            logger=logger,
        )
        processed = runner.run(
            stop_check=stop_event.is_set,
            max_events=int(max_events_env) if max_events_env else None,
            max_runtime_sec=float(max_runtime_env) if max_runtime_env else None,
            idle_exit_sec=float(idle_exit_env) if idle_exit_env else None,
        )
        log_event(logger, logging.INFO, "cdc-cold-consumer exited cleanly", events_processed=processed)
    finally:
        client.close()


if __name__ == "__main__":
    main()
