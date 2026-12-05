"""Single worker for all partitions, with durable Redis state and explicit Kafka commits."""

import base64
import json
import logging
import os
from pathlib import Path
import signal
from time import monotonic, time_ns

from broker import CONTROL_KEY, Registry, bootstrap_servers
from contract import GROUP, PARTITIONS, TOPIC, validate

APPLY = Path(__file__).parent.joinpath("lua/apply_batch.lua").read_text()
KEYS = ("state", "offsets", "seen", "events", "late", "partitions", "ready")
BATCH_SIZE = 250


def projection_prefix():
    return os.environ.get("REDIS_KEY_PREFIX", "") + "streaming:v2:"


def decode(message, registry, fixtures):
    value = message.value()
    row = {"partition": message.partition(), "offset": message.offset()}
    try:
        if message.key() == CONTROL_KEY:
            marker = json.loads(value)
            floor = marker.get("coverage_floor")
            cutoff = marker.get("barrier")
            if type(floor) is int and 0 <= floor <= 253402300799999:
                return {**row, "floor": floor}
            if fixtures and type(cutoff) is int and 0 <= cutoff <= 253402300799999:
                return {**row, "barrier": cutoff}
            raise ValueError("invalid stream control record")
        event = registry.decode(value)
        products, weight = validate(event)
        if message.key() != event["session_id"].encode():
            raise ValueError("key does not match session_id")
        _, observed = message.timestamp()
        if observed < 0:
            raise ValueError("missing Kafka timestamp")
        return {**row, "id": event["event_id"], "ts": event["event_timestamp_ms"], "observed": observed,
                "ingested": event["ingested_at_ms"], "products": products, "weight": weight,
                "raw": json.dumps(event, ensure_ascii=False)}
    except (ValueError, TypeError, KeyError, EOFError, OverflowError) as error:
        return {**row, "reason": "unparseable", "raw": json.dumps({
            "error": str(error), "schema_registry_frame_base64": base64.b64encode(value or b"").decode(),
        })}


def commit_batch(consumer, durable, records, offsets):
    cutoff = durable(records)
    if offsets:
        for result in consumer.commit(offsets=offsets, asynchronous=False) or ():
            if result.error is not None:
                raise RuntimeError(f"Kafka offset commit failed: {result.error}")
    return cutoff


class Projection:
    def __init__(self, redis, fixtures=False):
        self.redis = redis
        self.fixtures = fixtures
        self.keys = [projection_prefix() + key for key in KEYS]
        self.script = redis.register_script(APPLY)
        self.partitions = [str(partition) for partition in range(PARTITIONS)]

    def persist(self, records, now, started, eof):
        args = [json.dumps(records, ensure_ascii=False), now, started,
                json.dumps(dict.fromkeys(eof, True)), PARTITIONS, int(self.fixtures),
                json.dumps(self.partitions)]
        with self.redis.pipeline(transaction=False) as pipe:
            self.script(keys=self.keys[:-1], args=args, client=pipe)
            pipe.execute_command("WAITAOF", 1, 0, 3000)
            result, synced = pipe.execute()
        if synced[0] != 1:
            raise TimeoutError("Redis did not durably acknowledge exact trending state")
        return result

    def publish(self, cutoff):
        if cutoff:
            self.redis.set(self.keys[-1], f"{cutoff[0]}:{cutoff[1]}", ex=15)


def main():
    from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
    from redis import Redis

    logging.basicConfig(level=logging.INFO)
    fixtures = os.environ.get("STREAM_FIXTURES") == "1"
    registry = Registry()
    redis = Redis(host=os.environ.get("REDIS_HOST", "redis"), port=int(os.environ.get("REDIS_PORT", "6379")),
                  socket_timeout=5, socket_connect_timeout=3)
    projection = Projection(redis, fixtures)
    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers(), "group.id": GROUP,
        "allow.auto.create.topics": False, "enable.auto.commit": False, "enable.auto.offset.store": False,
        "enable.partition.eof": True, "auto.offset.reset": "error", "session.timeout.ms": 10_000,
    })
    started = time_ns() // 1_000_000
    eof = set()
    owned = False
    stopping = False

    def stop(_signal, _frame):
        nonlocal stopping
        stopping = True

    def assigned(client, partitions):
        nonlocal owned
        if {p.partition for p in partitions} != set(range(PARTITIONS)):
            raise RuntimeError("Exact trending requires one worker owning all three partitions")
        stored = redis.hmget(projection.keys[1], projection.partitions)
        committed = client.committed(partitions, timeout=8)
        for part in committed:
            durable_offset = int(stored[part.partition]) + 1 if stored[part.partition] is not None else 0
            earliest, high = client.get_watermark_offsets(part, timeout=8)
            if not earliest <= durable_offset <= high or part.offset > durable_offset:
                raise RuntimeError("Kafka log and durable Redis offsets disagree")
            if not earliest <= part.offset:
                part.offset = durable_offset
        eof.clear()
        client.assign(committed)
        owned = True

    def revoked(_client, _partitions):
        nonlocal owned
        owned = False
        redis.delete(projection.keys[-1])
        eof.clear()

    consumer.subscribe([TOPIC], on_assign=assigned, on_revoke=revoked, on_lost=revoked)
    signal.signal(signal.SIGTERM, stop)
    next_tick = 0.0
    try:
        while not stopping:
            records = []
            offsets = {}
            for message in consumer.consume(BATCH_SIZE, timeout=0.25):
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        eof.add(message.partition())
                        continue
                    raise KafkaException(message.error())
                eof.discard(message.partition())
                records.append(decode(message, registry, fixtures))
                offsets[message.partition()] = TopicPartition(TOPIC, message.partition(), message.offset() + 1)
            if owned and (records or monotonic() >= next_tick):
                cutoff = commit_batch(
                    consumer, lambda rows: projection.persist(rows, time_ns() // 1_000_000, started, eof),
                    records, list(offsets.values()))
                projection.publish(cutoff)
                next_tick = monotonic() + 1
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
