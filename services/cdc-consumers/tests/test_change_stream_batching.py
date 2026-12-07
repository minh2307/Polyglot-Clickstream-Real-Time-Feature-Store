"""Busy change streams must not delay delivery or shutdown until a batch fills."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import cdc.change_stream_runner as module


@pytest.fixture
def continuous_stream(monkeypatch):
    clock = SimpleNamespace(now=0.0, step=0.05, polls=0, missing=0)
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: clock.now))
    stream = MagicMock()
    stream.alive = True

    def poll():
        clock.now += clock.step
        clock.polls += 1
        return {"_id": {"token": clock.polls},
                "fullDocument": None if clock.polls <= clock.missing else {"event_id": str(clock.polls)}}

    stream.try_next.side_effect = poll
    db, checkpoints, sink, logger = (MagicMock() for _ in range(4))
    db["events"].watch.return_value.__enter__.return_value = stream
    checkpoints.load_resume_token.return_value = None
    deliveries = []
    sink.handle_batch.side_effect = lambda records: deliveries.append((clock.now, list(records)))
    runner = module.ChangeStreamRunner(db, "test", checkpoints, sink, logger)
    return runner, clock, sink, deliveries


def test_trickle_is_delivered_promptly_and_respects_runtime(continuous_stream):
    runner, clock, sink, deliveries = continuous_stream
    processed = runner.run(max_events=250, max_runtime_sec=1.0)
    assert deliveries[0][0] <= 0.15
    assert 0 < processed < 250
    assert clock.now <= 1.1
    assert sum(len(records) for _, records in deliveries) == processed
    sink.flush.assert_called_once()


def test_stop_during_buffered_reads_delivers_only_already_read_records(continuous_stream):
    runner, clock, sink, deliveries = continuous_stream
    clock.step = 0.0
    processed = runner.run(stop_check=lambda: clock.polls >= 1, max_events=250)
    assert processed == clock.polls == 1
    assert deliveries[0][1][0].resume_token == {"token": 1}
    sink.flush.assert_called_once()


def test_missing_documents_do_not_bypass_batch_deadline(continuous_stream):
    runner, clock, sink, deliveries = continuous_stream
    clock.missing = 3
    processed = runner.run(max_events=250, max_runtime_sec=0.1)
    assert processed == 0
    assert clock.now <= 0.2
    assert not deliveries
    sink.flush.assert_called_once()
