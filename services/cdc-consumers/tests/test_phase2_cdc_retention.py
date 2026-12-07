"""Unit and real Replica Set integration tests for Phase 2 CDC, Bronze, Watermarks, DLQ, and Retention Gate."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from bson import Decimal128, Timestamp
from pymongo import MongoClient
import pytest

from cdc.bronze_sink import BronzeArchiveSink, compute_sha256
from unittest.mock import MagicMock
from pymongo.errors import OperationFailure
from cdc.change_stream_runner import ChangeEventRecord, ChangeStreamHistoryLostError, ChangeStreamRunner
from cdc.checkpoints import CheckpointStore, DeadLetterRepository
from cdc.dlq_replay import replay_pending_dlq
from cdc.logging_utils import get_logger
from cdc.oplog_backfill import backfill_by_ingested_watermark
from cdc.retention_gate import RetentionGateService
from cdc.serialization import bson_to_json_safe

TEST_MONGO_URI = os.getenv(
    "TEST_MONGO_URI",
    "mongodb://mongodb:27017/clickstream_p2_test_db?replicaSet=rs0",
)
TEST_DB_NAME = "clickstream_p2_test_db"


@pytest.fixture()
def mongo_db():
    client = MongoClient(TEST_MONGO_URI)
    client.drop_database(TEST_DB_NAME)
    db = client[TEST_DB_NAME]
    db["events"].create_index([("event_id", 1)], unique=True)
    db["events"].create_index([("ingested_at", -1)])
    db["bronze_archive_watermarks"].create_index([("batch_seq", 1)], unique=True)
    db["retention_gate_state"].insert_one({
        "_id": "default",
        "last_contiguous_seq": 0,
        "last_contiguous_end_cluster_time": None,
        "last_safe_cutoff_ingested_at": None,
    })
    yield db
    client.drop_database(TEST_DB_NAME)
    client.close()


def make_event_doc(event_id: str, ingested_at: datetime, price_str: str = "18500000.75") -> dict:
    return {
        "event_id": event_id,
        "schema_version": "1.0",
        "event_type": "product_view",
        "source": "web_client",
        "user_id": "u_p2",
        "session_id": "s_p2",
        "event_timestamp": ingested_at - timedelta(seconds=1),
        "ingested_at": ingested_at,
        "payload": {
            "product_id": "laptop_001",
            "category": "Laptop",
            "price": Decimal128(price_str),
        },
    }


def test_decimal128_serializes_without_float_drift():
    doc = make_event_doc("evt_ser_0001", datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc), "18500000.75")
    converted = bson_to_json_safe(doc)
    assert converted["payload"]["price"] == "18500000.75"
    assert isinstance(converted["payload"]["price"], str)


def test_decimal128_scientific_notation_serializes_as_plain_decimal():
    assert bson_to_json_safe({'nested': [Decimal128('1.85E+7'), Decimal128('1E-7')]}) == {
        'nested': ['18500000', '0.0000001']}


def test_cold_consumer_crash_replay_and_independent_checkpoints(mongo_db, tmp_path: Path):
    logger = get_logger("test-cold-crash")
    cp_store = CheckpointStore(mongo_db)
    dlq_repo = DeadLetterRepository(mongo_db)
    now = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)

    # First batch of 3 events
    sink1 = BronzeArchiveSink(
        db=mongo_db,
        bronze_dir=tmp_path,
        checkpoint_store=cp_store,
        dlq_repo=dlq_repo,
        logger=logger,
        batch_max_events=2,
        flush_interval_sec=0.1,
    )
    runner1 = ChangeStreamRunner(mongo_db, "cdc-cold-consumer", cp_store, sink1, logger, await_timeout_ms=200)

    # Start Change Stream before inserting first 3 events
    # To simulate real live stream in single thread, insert initial event and open from start using cluster_time
    # Insert 3 events while runner1 runs up to max_events=3
    import threading
    def insert_batch(start_idx: int, count: int) -> None:
        import time as _t
        _t.sleep(0.3)
        for idx in range(start_idx, start_idx + count):
            mongo_db["events"].insert_one(
                make_event_doc(f"evt_p2_c_{idx:04d}", now + timedelta(seconds=idx))
            )

    t1 = threading.Thread(target=insert_batch, args=(1, 3))
    t1.start()
    count1 = runner1.run(max_events=3, max_runtime_sec=5.0)
    t1.join()
    assert count1 == 3

    cp_cold = mongo_db["cdc_checkpoints"].find_one({"_id": "cdc-cold-consumer"})
    assert cp_cold is not None
    assert cp_cold["events_processed"] == 3
    assert mongo_db["cdc_checkpoints"].find_one({"_id": "cdc-hot-consumer"}) is None

    # Insert 2 more events AFTER consumer stopped ("crash"), then resume from checkpoint
    for idx in range(4, 6):
        mongo_db["events"].insert_one(
            make_event_doc(f"evt_p2_c_{idx:04d}", now + timedelta(seconds=idx))
        )

    sink2 = BronzeArchiveSink(
        db=mongo_db,
        bronze_dir=tmp_path,
        checkpoint_store=cp_store,
        dlq_repo=dlq_repo,
        logger=logger,
        batch_max_events=10,
        flush_interval_sec=0.1,
    )
    runner2 = ChangeStreamRunner(mongo_db, "cdc-cold-consumer", cp_store, sink2, logger, await_timeout_ms=200)
    count2 = runner2.run(max_events=2, max_runtime_sec=5.0)
    assert count2 == 2

    # Verify all 5 events archived, contiguous batch_seq 1..3, and exact prev_end_cluster_time chain
    watermarks = list(mongo_db["bronze_archive_watermarks"].find().sort("batch_seq", 1))
    assert [w["batch_seq"] for w in watermarks] == [1, 2, 3]
    assert watermarks[0]["prev_end_cluster_time"] is None
    assert watermarks[1]["prev_end_cluster_time"] == watermarks[0]["end_cluster_time"]
    assert watermarks[2]["prev_end_cluster_time"] == watermarks[1]["end_cluster_time"]

    archived_ids = []
    for w in watermarks:
        p = Path(w["file_path"])
        assert p.exists()
        assert compute_sha256(p) == w["sha256"]
        for line in p.read_text(encoding="utf-8").splitlines():
            obj = json.loads(line)
            archived_ids.append(obj["event_id"])
            assert obj["payload"]["price"] == "18500000.75"
    assert sorted(archived_ids) == [f"evt_p2_c_{i:04d}" for i in range(1, 6)]


def test_retention_gate_detects_gap_and_protects_unarchived_events(mongo_db, tmp_path: Path):
    base = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    f1 = tmp_path / "b1.jsonl"
    f1.write_text('{"event_id":"evt_g1"}\n', encoding="utf-8")
    f3 = tmp_path / "b3.jsonl"
    f3.write_text('{"event_id":"evt_g3"}\n', encoding="utf-8")

    # Events spanning B1 (10:00-10:02), missing B2 (10:05), B3 (10:10)
    mongo_db["events"].insert_many([
        make_event_doc("evt_g_1a", base),
        make_event_doc("evt_g_1b", base + timedelta(minutes=2)),  # boundary of B1
        make_event_doc("evt_g_2_missing", base + timedelta(minutes=5)),
        make_event_doc("evt_g_3", base + timedelta(minutes=10)),
    ])

    ct1_start, ct1_end = Timestamp(100, 1), Timestamp(100, 2)
    ct3_start, ct3_end = Timestamp(300, 1), Timestamp(300, 2)

    # Insert B1 (seq=1) and B3 (seq=3), skipping seq=2!
    mongo_db["bronze_archive_watermarks"].insert_many([
        {
            "_id": "b1",
            "batch_seq": 1,
            "prev_batch_seq": 0,
            "start_cluster_time": ct1_start,
            "end_cluster_time": ct1_end,
            "prev_end_cluster_time": None,
            "ingest_date": "2026-12-01",
            "min_ingested_at": base,
            "max_ingested_at": base + timedelta(minutes=2),
            "event_count": 2,
            "file_path": str(f1),
            "sha256": compute_sha256(f1),
            "archive_status": "COMMITTED",
            "retention_marked": False,
        },
        {
            "_id": "b3",
            "batch_seq": 3,
            "prev_batch_seq": 2,
            "start_cluster_time": ct3_start,
            "end_cluster_time": ct3_end,
            "prev_end_cluster_time": Timestamp(200, 2),
            "ingest_date": "2026-12-01",
            "min_ingested_at": base + timedelta(minutes=10),
            "max_ingested_at": base + timedelta(minutes=10),
            "event_count": 1,
            "file_path": str(f3),
            "sha256": compute_sha256(f3),
            "archive_status": "COMMITTED",
            "retention_marked": False,
        },
    ])

    gate = RetentionGateService(mongo_db)
    res = gate.run_once(retention_days=30)

    assert res.gap_detected is True
    assert res.gap_at_seq == 2
    assert res.contiguous_batches_marked == 1
    assert res.last_contiguous_seq == 1

    # Because gap_detected=True, strict < 10:02 applies: evt_g_1a marked, evt_g_2_missing and evt_g_3 NEVER marked
    assert "expires_at" in mongo_db["events"].find_one({"event_id": "evt_g_1a"})
    assert "expires_at" not in mongo_db["events"].find_one({"event_id": "evt_g_2_missing"})
    assert "expires_at" not in mongo_db["events"].find_one({"event_id": "evt_g_3"})
    assert mongo_db["bronze_archive_watermarks"].find_one({"_id": "b1"})["retention_marked"] is True
    assert mongo_db["bronze_archive_watermarks"].find_one({"_id": "b3"})["retention_marked"] is False


def test_retention_gate_crash_safe_two_phase_and_boundary_millisecond(mongo_db, tmp_path: Path):
    t1 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    t_boundary = datetime(2026, 12, 1, 10, 5, 0, tzinfo=timezone.utc)
    f1 = tmp_path / "b1.jsonl"
    f1.write_text('{"event_id":"evt_b1"}\n', encoding="utf-8")

    # Two events share exact boundary millisecond t_boundary: one archived in B1, one unarchived!
    mongo_db["events"].insert_many([
        make_event_doc("evt_before_boundary", t1),
        make_event_doc("evt_at_boundary_unarchived", t_boundary),
    ])
    mongo_db["bronze_archive_watermarks"].insert_one({
        "_id": "b1",
        "batch_seq": 1,
        "prev_batch_seq": 0,
        "start_cluster_time": Timestamp(10, 1),
        "end_cluster_time": Timestamp(10, 2),
        "prev_end_cluster_time": None,
        "ingest_date": "2026-12-01",
        "min_ingested_at": t1,
        "max_ingested_at": t_boundary,
        "event_count": 1,
        "file_path": str(f1),
        "sha256": compute_sha256(f1),
        "archive_status": "COMMITTED",
        "retention_marked": False,
    })

    # Simulate crash right after Phase A before Phase B updates retention_marked
    def crash_hook():
        raise RuntimeError("Simulated crash between Phase A and Phase B")

    crashing_gate = RetentionGateService(mongo_db, post_phase_a_hook=crash_hook)
    with pytest.raises(RuntimeError, match="Simulated crash"):
        crashing_gate.run_once(retention_days=30)

    # Phase A succeeded on evt_before_boundary, boundary doc untouched, Phase B not yet committed
    assert "expires_at" in mongo_db["events"].find_one({"event_id": "evt_before_boundary"})
    assert "expires_at" not in mongo_db["events"].find_one({"event_id": "evt_at_boundary_unarchived"})
    assert mongo_db["bronze_archive_watermarks"].find_one({"_id": "b1"})["retention_marked"] is False

    # Re-run cleanly after crash -> idempotent completion
    recovered_gate = RetentionGateService(mongo_db)
    res2 = recovered_gate.run_once(retention_days=30)
    assert res2.events_marked == 0
    assert res2.contiguous_batches_marked == 1
    assert mongo_db["bronze_archive_watermarks"].find_one({"_id": "b1"})["retention_marked"] is True
    assert "expires_at" not in mongo_db["events"].find_one({"event_id": "evt_at_boundary_unarchived"})


def test_poison_event_dlq_replay_and_oplog_backfill(mongo_db, tmp_path: Path):
    logger = get_logger("test-dlq-backfill")
    cp_store = CheckpointStore(mongo_db)
    dlq_repo = DeadLetterRepository(mongo_db)
    sink = BronzeArchiveSink(
        db=mongo_db,
        bronze_dir=tmp_path,
        checkpoint_store=cp_store,
        dlq_repo=dlq_repo,
        logger=logger,
        max_retries=2,
        retry_base_sec=0.0,
    )

    now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    # Non-serializable object triggers retry exhaustion -> DLQ inside BronzeArchiveSink
    poison_doc = {
        "event_id": "evt_poison_001",
        "ingested_at": now,
        "payload": {"bad_obj": object()},
    }
    sink.handle_change(ChangeEventRecord({"_data": "tok_poison"}, Timestamp(99, 1), poison_doc))
    sink.flush()
    pending_dlq = mongo_db["dead_letter_events"].find_one({"event_id": "evt_poison_001"})
    assert pending_dlq is not None
    assert pending_dlq["status"] == "PENDING_REPLAY"
    assert pending_dlq["retry_count"] == 2

    replayed_items = []
    replayed = replay_pending_dlq(mongo_db, "cdc-cold-consumer", replayed_items.append, logger)
    assert replayed == 1
    assert replayed_items[0]["event_id"] == "evt_poison_001"
    assert mongo_db["dead_letter_events"].find_one({"event_id": "evt_poison_001"})["status"] == "REPLAYED"

    # Test oplog watermark backfill
    good_doc = make_event_doc("evt_good_after_poison", now + timedelta(seconds=1))
    mongo_db["events"].insert_one(good_doc)
    backfilled = backfill_by_ingested_watermark(
        mongo_db,
        since_ingested_at=now,
        sink_handler=sink.handle_change,
        flush_fn=sink.flush,
        logger=logger,
    )
    assert backfilled == 1
    assert mongo_db["bronze_archive_watermarks"].count_documents({}) == 1


def test_retention_gate_halts_on_corrupted_bronze_sha256(mongo_db, tmp_path: Path):
    base = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    f1 = tmp_path / "b1_tampered.jsonl"
    f1.write_text('{"event_id":"evt_t1"}\n', encoding="utf-8")
    mongo_db["events"].insert_one(make_event_doc("evt_t1", base))
    mongo_db["bronze_archive_watermarks"].insert_one({
        "_id": "b1",
        "batch_seq": 1,
        "prev_batch_seq": 0,
        "start_cluster_time": Timestamp(1, 1),
        "end_cluster_time": Timestamp(1, 2),
        "prev_end_cluster_time": None,
        "ingest_date": "2026-12-01",
        "min_ingested_at": base,
        "max_ingested_at": base + timedelta(seconds=10),
        "event_count": 1,
        "file_path": str(f1),
        "sha256": "0" * 64,  # mismatch
        "archive_status": "COMMITTED",
        "retention_marked": False,
    })

    res = RetentionGateService(mongo_db).run_once()
    assert res.gap_detected is True
    assert res.gap_at_seq == 1
    assert res.events_marked == 0
    assert "expires_at" not in mongo_db["events"].find_one({"event_id": "evt_t1"})


def test_change_stream_history_lost_raises_explicit_error():
    mock_stream = MagicMock()
    mock_stream.__enter__.return_value = mock_stream
    mock_stream.alive = True
    mock_stream.try_next.side_effect = OperationFailure(
        "ChangeStreamHistoryLost", code=280, details={"codeName": "ChangeStreamHistoryLost"}
    )
    mock_events = MagicMock()
    mock_events.watch.return_value = mock_stream
    mock_db = {"events": mock_events}

    cp_store = MagicMock()
    cp_store.load_resume_token.return_value = {"_data": "stale"}
    sink = MagicMock()

    runner = ChangeStreamRunner(mock_db, "cdc-cold-consumer", cp_store, sink, get_logger("test-hist-lost"))
    with pytest.raises(ChangeStreamHistoryLostError):
        runner.run()
    sink.flush.assert_called_once()



def test_committed_archive_recovers_checkpoint_and_ignores_boundary_redelivery(mongo_db, tmp_path):
    store = CheckpointStore(mongo_db)
    repo = DeadLetterRepository(mongo_db)
    logger = get_logger("cold-commit-test")
    event = ChangeEventRecord({"_data": "opaque"}, Timestamp(100, 1),
                              make_event_doc("evt_committed_1", datetime.now(timezone.utc)))

    def crash(_batch):
        raise RuntimeError("crash after COMMITTED watermark")

    args = (mongo_db, tmp_path, store, repo, logger)
    sink = BronzeArchiveSink(*args, post_watermark_hook=crash)
    sink.handle_change(event)
    with pytest.raises(RuntimeError, match="crash after"):
        sink.flush()
    assert store.load_resume_token("cdc-cold-consumer") is None
    recovered = BronzeArchiveSink(*args)
    assert store.load_resume_token("cdc-cold-consumer") == event.resume_token
    recovered.handle_change(event)
    recovered.flush()
    assert len(list(tmp_path.rglob("*.jsonl"))) == 1
    assert mongo_db.cdc_checkpoints.find_one({"_id": "cdc-cold-consumer"})["events_processed"] == 1
