"""Tests for Phase 3 Hot Consumer Lua atomicity, sliding features, trending buckets, cart transitions, and rebuild."""

from datetime import datetime, timedelta, timezone
import json
import os
import threading
import time
from bson import Decimal128
from pymongo import MongoClient
import pytest
import redis
from redis.exceptions import ResponseError

from cdc.change_stream_runner import ChangeEventRecord, ChangeStreamRunner
from cdc.checkpoints import CheckpointStore, DeadLetterRepository
from cdc.hot_sink import HotRedisSink, to_minor_units
from cdc.logging_utils import get_logger
from cdc.rebuild_redis import rebuild_redis_from_mongo

TEST_MONGO_URI = os.getenv(
    "TEST_MONGO_URI",
    "mongodb://mongodb:27017/clickstream_p3_test_db?replicaSet=rs0",
)
TEST_DB_NAME = "clickstream_p3_test_db"
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
TEST_PREFIX = "p3test:"


@pytest.fixture()
def mongo_and_redis():
    mongo = MongoClient(TEST_MONGO_URI)
    mongo.drop_database(TEST_DB_NAME)
    db = mongo[TEST_DB_NAME]
    db["events"].create_index([("event_id", 1)], unique=True)

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    # Clean only prefixed keys
    for key in r.scan_iter(f"{TEST_PREFIX}*"):
        r.delete(key)

    yield db, r

    for key in r.scan_iter(f"{TEST_PREFIX}*"):
        r.delete(key)
    r.close()
    mongo.drop_database(TEST_DB_NAME)
    mongo.close()


def test_to_minor_units_precision():
    assert to_minor_units(Decimal128("18500000.75")) == 1850000075
    assert to_minor_units("10.5") == 1050
    assert to_minor_units(100) == 10000


def test_lua_validate_before_mutate_and_idempotency(mongo_and_redis):
    db, r = mongo_and_redis
    logger = get_logger("test-p3-lua")
    now_ms = int(datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    sink = HotRedisSink(
        db=db,
        redis_client=r,
        checkpoint_store=CheckpointStore(db),
        dlq_repo=DeadLetterRepository(db),
        logger=logger,
        key_prefix=TEST_PREFIX,
        now_ms_fn=lambda: now_ms,
        batch_checkpoint_size=1,
    )

    # 1. Malformed event fails Validate-Before-Mutate -> routed to DLQ, marker NOT set
    bad_rec = ChangeEventRecord(
        resume_token={"_data": "t1"},
        cluster_time=None,
        full_document={
            "event_id": "evt_bad_lua_1",
            "event_type": "add_to_cart",
            "user_id": "u1",
            "session_id": "s1",
            "event_timestamp": datetime(2026, 12, 1, 11, 59, 0, tzinfo=timezone.utc),
            "payload": {"product_id": "p1", "quantity": 0, "unit_price": Decimal128("10.00")},
        },
    )
    sink.handle_change(bad_rec)
    assert r.exists(f"{TEST_PREFIX}processed:hot:evt_bad_lua_1") == 0
    assert db["dead_letter_events"].count_documents({"event_id": "evt_bad_lua_1"}) == 1

    # 2. Valid product_view updates per-entity ZSET, 5m trending bucket, recent_views, session, and 72h marker
    view_rec = ChangeEventRecord(
        resume_token={"_data": "t2"},
        cluster_time=None,
        full_document={
            "event_id": "evt_view_1",
            "event_type": "product_view",
            "user_id": "u1",
            "session_id": "s1",
            "event_timestamp": datetime(2026, 12, 1, 11, 59, 0, tzinfo=timezone.utc),
            "payload": {"product_id": "laptop_001", "category": "Laptop", "price": Decimal128("18500000.00")},
            "context": {"device": {"type": "desktop"}, "utm": {"source": "google"}},
        },
    )
    sink.handle_change(view_rec)
    assert r.ttl(f"{TEST_PREFIX}processed:hot:evt_view_1") > 250000  # ~72h
    assert r.zcard(f"{TEST_PREFIX}feature:product:laptop_001:views") == 1
    assert r.zcard(f"{TEST_PREFIX}feature:user:u1:views") == 1

    # Replay same event_id -> idempotent skip, score stays 1.0
    sink.handle_change(view_rec)
    bucket_epoch = (int(datetime(2026, 12, 1, 11, 59, 0, tzinfo=timezone.utc).timestamp()) // 300) * 300
    assert r.zscore(f"{TEST_PREFIX}trending:products:5m:{bucket_epoch}", "laptop_001") == 1.0


def test_late_arriving_event_and_out_of_order_cart_and_rebuild(mongo_and_redis):
    db, r = mongo_and_redis
    logger = get_logger("test-p3-cart")
    now_dt = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    now_ms = int(now_dt.timestamp() * 1000)

    # Insert events into MongoDB:
    # 1) Late product_view (2h old -> skipped from 1h Redis window, recorded in processed marker)
    # 2) add_to_cart -> checkout_completed -> out-of-order stale remove_from_cart (ignored!)
    # 3) New cycle add_to_cart -> cart_cycle becomes 2!
    events = [
        {
            "event_id": "evt_late_view_2h",
            "event_type": "product_view",
            "user_id": "u_cart",
            "session_id": "s_cart",
            "event_timestamp": now_dt - timedelta(hours=2),
            "payload": {"product_id": "old_item", "category": "Laptop", "price": Decimal128("100.00")},
        },
        {
            "event_id": "evt_c1_add",
            "event_type": "add_to_cart",
            "user_id": "u_cart",
            "session_id": "s_cart",
            "event_timestamp": now_dt - timedelta(minutes=10),
            "payload": {"product_id": "laptop_001", "quantity": 1, "unit_price": Decimal128("1000.00")},
        },
        {
            "event_id": "evt_c1_checkout_done",
            "event_type": "checkout_completed",
            "user_id": "u_cart",
            "session_id": "s_cart",
            "event_timestamp": now_dt - timedelta(minutes=5),
            "payload": {
                "order_id": "ord_1",
                "total_amount": Decimal128("1000.00"),
                "item_count": 1,
                "items": [{"product_id": "laptop_001", "quantity": 1, "unit_price": Decimal128("1000.00")}],
            },
        },
        {
            # Out-of-order stale remove arriving after checkout_completed (older timestamp!)
            "event_id": "evt_c1_stale_rem",
            "event_type": "remove_from_cart",
            "user_id": "u_cart",
            "session_id": "s_cart",
            "event_timestamp": now_dt - timedelta(minutes=8),
            "payload": {"product_id": "laptop_001", "quantity": 1},
        },
        {
            # New cart cycle after COMPLETED
            "event_id": "evt_c2_add",
            "event_type": "add_to_cart",
            "user_id": "u_cart",
            "session_id": "s_cart",
            "event_timestamp": now_dt - timedelta(minutes=1),
            "payload": {"product_id": "mouse_001", "quantity": 2, "unit_price": Decimal128("50.50")},
        },
    ]
    db["events"].insert_many(events)

    replayed = rebuild_redis_from_mongo(
        db=db,
        redis_client=r,
        lookback_hours=24,
        key_prefix=TEST_PREFIX,
        abandon_timeout_sec=1800,
        now_ms=now_ms,
        logger=logger,
    )
    assert replayed == 5

    # Late 2h view skipped from 1h window
    assert r.zcard(f"{TEST_PREFIX}feature:product:old_item:views") == 0
    # 24h user cart adds includes both c1 and c2
    assert r.zcard(f"{TEST_PREFIX}feature:user:u_cart:cart_adds") == 2

    cart = r.hgetall(f"{TEST_PREFIX}cart:active:s_cart")
    assert cart["status"] == "ACTIVE"
    assert cart["cart_cycle"] == "2"
    assert cart["item_count"] == "2"
    assert cart["cart_value_minor"] == "10100"  # 2 * 50.50 * 100
    assert r.zscore(f"{TEST_PREFIX}cart:abandon:pending", "s_cart") is not None
    # Verify rebuild did NOT write fake resume_token checkpoint
    assert db["cdc_checkpoints"].find_one({"_id": "cdc-hot-consumer"}) is None


def test_live_change_stream_hot_consumer_integration(mongo_and_redis):
    db, r = mongo_and_redis
    logger = get_logger("test-p3-live-stream")
    cp_store = CheckpointStore(db)
    dlq_repo = DeadLetterRepository(db)
    sink = HotRedisSink(
        db=db,
        redis_client=r,
        checkpoint_store=cp_store,
        dlq_repo=dlq_repo,
        logger=logger,
        key_prefix=TEST_PREFIX,
        batch_checkpoint_size=10,
    )
    runner = ChangeStreamRunner(db, "cdc-hot-consumer", cp_store, sink, logger, await_timeout_ms=200)

    now_dt = datetime.now(timezone.utc) - timedelta(seconds=5)

    def producer():
        time.sleep(0.3)
        db["events"].insert_many([
            {
                "event_id": "evt_live_hot_1",
                "event_type": "product_view",
                "user_id": "u_live",
                "session_id": "s_live",
                "event_timestamp": now_dt,
                "payload": {"product_id": "p_live", "category": "Laptop", "price": Decimal128("500.00")},
            },
            {
                "event_id": "evt_live_hot_2",
                "event_type": "add_to_cart",
                "user_id": "u_live",
                "session_id": "s_live",
                "event_timestamp": now_dt + timedelta(seconds=1),
                "payload": {"product_id": "p_live", "quantity": 1, "unit_price": Decimal128("500.00")},
            },
        ])

    t = threading.Thread(target=producer)
    t.start()
    count = runner.run(max_events=2, max_runtime_sec=5.0)
    t.join()

    assert count == 2
    assert r.zcard(f"{TEST_PREFIX}feature:product:p_live:views") == 1
    assert r.zcard(f"{TEST_PREFIX}feature:product:p_live:cart_adds") == 1
    assert r.lrange(f"{TEST_PREFIX}user:u_live:recent_views", 0, -1) == ["p_live"]
    assert db["cdc_checkpoints"].find_one({"_id": "cdc-hot-consumer"})["events_processed"] == 2


def test_redis_oom_halts_checkpoint_without_dlq_or_loss(mongo_and_redis):
    from unittest.mock import MagicMock
    db, _ = mongo_and_redis
    mock_redis = MagicMock()
    mock_script = MagicMock(side_effect=ResponseError("OOM command not allowed when used memory > 'maxmemory'."))
    mock_redis.register_script.return_value = mock_script
    cp_store = MagicMock()
    dlq_repo = MagicMock()

    sink = HotRedisSink(
        db=db,
        redis_client=mock_redis,
        checkpoint_store=cp_store,
        dlq_repo=dlq_repo,
        logger=get_logger("test-oom"),
        key_prefix=TEST_PREFIX,
        batch_checkpoint_size=1,
    )
    rec = ChangeEventRecord(
        resume_token={"_data": "t_oom"},
        cluster_time=None,
        full_document={
            "event_id": "evt_oom_1",
            "event_type": "product_view",
            "user_id": "u1",
            "session_id": "s1",
            "event_timestamp": datetime.now(timezone.utc),
            "payload": {"product_id": "p1", "category": "Laptop", "price": Decimal128("100.00")},
        },
    )
    with pytest.raises(ResponseError, match="OOM"):
        sink.handle_change(rec)
    cp_store.save_checkpoint.assert_not_called()
    dlq_repo.record_failure.assert_not_called()


def test_hot_pipeline_checkpoints_once_and_replays_after_checkpoint_crash(mongo_and_redis):
    from unittest.mock import Mock
    db, r = mongo_and_redis
    now = datetime.now(timezone.utc)
    records = [ChangeEventRecord({'token': i}, None, {
        'event_id': f'evt_pipeline_{i:04}', 'event_type': 'product_view',
        'user_id': 'pipeline_user', 'session_id': 'pipeline_session',
        'event_timestamp': now, 'ingested_at': now,
        'payload': {'product_id': 'pipeline_product'},
    }) for i in range(250)]
    checkpoints = Mock()
    checkpoints.save_checkpoint.side_effect = RuntimeError('checkpoint unavailable')
    sink = HotRedisSink(db, r, checkpoints, DeadLetterRepository(db), get_logger('pipeline-crash'),
                        key_prefix=TEST_PREFIX)
    with pytest.raises(RuntimeError, match='checkpoint unavailable'):
        sink.handle_batch(records)
    assert r.zcard(TEST_PREFIX + 'feature:product:pipeline_product:views') == 250
    assert r.hget(TEST_PREFIX + 'session:pipeline_session', 'event_count') == '250'
    checkpoints.save_checkpoint.assert_called_once()
    store = CheckpointStore(db)
    resumed = HotRedisSink(db, r, store, DeadLetterRepository(db), get_logger('pipeline-resume'),
                          key_prefix=TEST_PREFIX)
    resumed.handle_batch(records)
    assert r.hget(TEST_PREFIX + 'session:pipeline_session', 'event_count') == '250'
    cp = db.cdc_checkpoints.find_one({'_id': 'cdc-hot-consumer'})
    assert cp['resume_token'] == records[-1].resume_token
    assert cp['events_processed'] == 250


def test_hot_pipeline_poison_does_not_skip_good_events(mongo_and_redis):
    db, r = mongo_and_redis
    now = datetime.now(timezone.utc)
    docs = [dict(event_id=f'evt_pipeline_poison_{i}', event_type='product_view', user_id='pipeline_user',
                 session_id='poison_session', event_timestamp=now, payload={'product_id': 'p'})
            for i in range(3)]
    docs[1].update(event_type='add_to_cart', payload={'product_id': 'p', 'quantity': 0, 'unit_price': '1.00'})
    records = [ChangeEventRecord({'token': i}, None, doc) for i, doc in enumerate(docs)]
    sink = HotRedisSink(db, r, CheckpointStore(db), DeadLetterRepository(db), get_logger('pipeline-poison'),
                        key_prefix=TEST_PREFIX)
    sink.handle_batch(records)
    assert r.zcard(TEST_PREFIX + 'feature:product:p:views') == 2
    assert db.dead_letter_events.count_documents({}) == 1
    assert db.cdc_checkpoints.find_one({'_id': 'cdc-hot-consumer'})['resume_token'] == records[-1].resume_token


@pytest.mark.parametrize("failed_index", [0, 1])
def test_hot_pipeline_oom_never_checkpoints_past_failed_record(failed_index):
    from unittest.mock import MagicMock
    client, store, dlq = MagicMock(), MagicMock(), MagicMock()
    pipe = client.pipeline.return_value.__enter__.return_value
    pipe.execute.return_value = [1] * failed_index + [ResponseError('OOM command not allowed')]
    attempts = iter([0] * failed_index + [ResponseError('OOM command not allowed')])

    def script(*args, **kwargs):
        if 'client' not in kwargs:
            result = next(attempts)
            if isinstance(result, Exception):
                raise result
            return result

    client.register_script.return_value.side_effect = script
    sink = HotRedisSink(MagicMock(), client, store, dlq, get_logger('pipeline-oom'), batch_checkpoint_size=1)
    now = datetime.now(timezone.utc)
    records = [ChangeEventRecord({'token': i}, None, dict(event_id=f'evt_pipeline_oom_{i}', event_type='product_view',
        user_id='u', session_id='s', event_timestamp=now, payload={'product_id': 'p'})) for i in range(failed_index + 1)]
    with pytest.raises(ResponseError, match='OOM'):
        sink.handle_batch(records)
    sink.flush()
    if failed_index == 0:
        store.save_checkpoint.assert_not_called()
    else:
        store.save_checkpoint.assert_called_once()
        assert store.save_checkpoint.call_args.kwargs['resume_token'] == {'token': 0}
    dlq.record_failure.assert_not_called()
