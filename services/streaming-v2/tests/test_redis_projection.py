import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from worker import Projection, projection_prefix

QUERY = Path(__file__).resolve().parents[2].joinpath(
    "ingestion-serving-api/src/main/resources/lua/query_trending_exact.lua").read_text()
NOW = 5_000_000
CUTOFF = 4_500_000
REDIS_URL = os.environ.get("STREAM_TEST_REDIS_URL")


def row(partition, offset, **fields):
    return dict(partition=partition, offset=offset, **fields)


def event(partition, offset, event_id, timestamp, products=("p",), weight=1, ingested=NOW):
    return row(partition, offset, id=event_id, ts=timestamp, ingested=ingested, observed=NOW,
               products=products, weight=weight, raw=json.dumps({"event_id": event_id}))


@unittest.skipUnless(REDIS_URL, "set STREAM_TEST_REDIS_URL to a scratch Redis 7.2+ with AOF")
class RedisProjectionTest(unittest.TestCase):
    def setUp(self):
        from redis import Redis

        self.env = patch.dict(os.environ, REDIS_KEY_PREFIX=f"test-phase11:{uuid.uuid4().hex}:")
        self.env.start()
        self.addCleanup(self.env.stop)
        self.redis = Redis.from_url(REDIS_URL, decode_responses=True)
        self.addCleanup(self.redis.close)
        self.addCleanup(lambda: self.redis.delete(*list(self.redis.scan_iter(projection_prefix() + "*"))))
        self.projection = Projection(self.redis, fixtures=True)
        self.keys = self.projection.keys

    def apply(self, records, tick=NOW, eof=()):
        cutoff = self.projection.persist(records, tick, NOW, eof)
        self.projection.publish(cutoff)
        return cutoff

    def query(self, end="", fractional="0", limit=10):
        return self.redis.eval(QUERY, 3, self.keys[-1], self.keys[3], projection_prefix() + "cache",
                               end, fractional, limit)

    def test_inclusive_window_tie_break_and_barrier_finalizes_all_partitions(self):
        self.apply([row(p, 0, floor=0) for p in range(3)])
        self.assertEqual(self.apply([
            event(0, 1, "lower", CUTOFF - 3_600_000, ("a",), 3),
            event(1, 1, "outside", CUTOFF - 3_600_001, ("excluded",)),
            event(1, 2, "upper", CUTOFF, ("b",), 3),
            event(2, 1, "above", CUTOFF + 1, ("future",)),
            row(0, 2, barrier=CUTOFF), row(1, 3, barrier=CUTOFF),
        ]), [])
        self.assertEqual(self.query(), [])
        self.assertEqual(self.apply([row(2, 2, barrier=CUTOFF)]), [CUTOFF, 0])
        self.assertEqual(self.query(limit=1), [CUTOFF, "a", "3"])
        self.assertEqual(self.query(), [CUTOFF, "a", "3", "b", "3"])
        self.assertEqual(self.query(CUTOFF - 1, "1"), [CUTOFF - 1, "a", "3"])
        self.assertEqual(self.query(CUTOFF, "1"), [])
        self.assertEqual(self.query(CUTOFF + 1), [])

    def test_replay_and_late_lanes_never_change_a_finalized_snapshot(self):
        offsets = [row(p, 0, floor=0) for p in range(3)]
        offsets += [event(0, 1, "first", CUTOFF, ("a",))]
        offsets += [row(p, 2, barrier=CUTOFF) for p in range(3)]
        self.apply(offsets)
        self.apply(offsets)
        self.apply([event(1, 3, "first", CUTOFF, ("a",)),
                    event(0, 3, "late", CUTOFF, ("a",), 5),
                    event(1, 4, "bounds", NOW + 300_001),
                    event(2, 3, "before_epoch", -1),
                    event(2, 4, "future_ingest", NOW, ingested=NOW + 300_001),
                    row(2, 5, reason="unparseable", raw="invalid frame"),
                    event(1, 5, "late", CUTOFF, ("a",), 5)])
        self.assertEqual(self.query(), [CUTOFF, "a", "1"])
        self.assertEqual(self.redis.hmget(self.keys[0], ["post_watermark", "out_of_bounds", "unparseable"]),
                         ["1", "3", "1"])
        self.assertEqual([entry["reason"] for _, entry in self.redis.xrange(self.keys[4])],
                         ["post_watermark", "out_of_bounds", "out_of_bounds", "out_of_bounds", "unparseable"])

    def test_watermark_min_active_idle_after_60s_and_monotonic_after_reactivation(self):
        self.projection = Projection(self.redis)
        self.apply([row(p, 0, floor=0) for p in range(3)])
        self.assertEqual(self.apply([event(0, 1, "first", 4_900_000),
                                     event(1, 1, "second", 4_850_000)]), [])
        # Unseen partition 2 is eligible for idleness only after reaching broker EOF.
        self.assertEqual(self.apply([], NOW + 59_999, (2,)), [])
        self.assertEqual(self.apply([], NOW + 60_000), [])
        self.assertEqual(self.apply([], NOW + 60_000, (2,)), [4_550_000, 0])
        self.assertEqual(self.apply([event(0, 2, "out_of_order", 4_600_000),
                                     event(2, 1, "stale", 4_400_000)], NOW + 60_001, (1,)),
                         [4_550_000, 0])
        self.assertEqual(self.apply([event(2, 2, "reactivated", 4_950_000)], NOW + 60_002, (1,)),
                         [4_600_000, 0])
        self.assertEqual(self.query(), [4_600_000, "p", "1"])

    def test_partition_cutoff_and_scores_publish_only_after_durable_ack(self):
        markers = [row(p, 0, floor=CUTOFF) for p in range(3)]
        records = [event(0, 1, "event", CUTOFF), *[row(p, 2, barrier=CUTOFF) for p in range(3)]]
        self.apply(markers)
        cutoff = self.projection.persist(records, NOW, NOW, ())
        self.assertEqual(self.query(), [])
        self.projection.publish(cutoff)
        self.assertEqual(self.query(), [CUTOFF, "p", "1"])
        self.assertEqual(self.query(CUTOFF - 1), [])
