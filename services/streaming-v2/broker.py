"""Redpanda topics, acknowledged production, and Schema Registry framing."""

import io
import json
import os
from pathlib import Path
import struct
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from contract import DLQ_TOPIC, PARTITIONS, TOPIC

SUBJECT = f"{TOPIC}-value"
SCHEMA = Path(__file__).parent / "schemas/event-v1.avsc"
PRODUCER_CONFIG = {
    "enable.idempotence": True, "acks": "all", "max.in.flight.requests.per.connection": 1,
    "retries": 10, "delivery.timeout.ms": 15_000,
}
CONTROL_KEY = b""  # Valid session IDs are nonempty.


def bootstrap_servers():
    return os.environ.get("STREAM_KAFKA", "redpanda:9092")


def create_topics():
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    # Kafka retention covers recent recovery; Mongo and Silver remain the long-term sources.
    configs = {"retention.ms": "-1", "retention.bytes": str(1024**3), "segment.bytes": str(64 * 1024**2)}
    admin = AdminClient({"bootstrap.servers": bootstrap_servers()})
    for future in admin.create_topics([
        NewTopic(TOPIC, PARTITIONS, 1, config=configs),
        NewTopic(DLQ_TOPIC, 1, 1, config={**configs, "retention.bytes": str(256 * 1024**2)}),
    ], operation_timeout=10, request_timeout=15).values():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


class Registry:
    def __init__(self):
        from fastavro import parse_schema

        self.base = os.environ.get("STREAM_REGISTRY", "http://redpanda:8081").rstrip("/")
        self.schema = json.loads(SCHEMA.read_text())
        self.reader = parse_schema(self.schema)
        self.writers = {}

    def request(self, path, method="GET", body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = Request(self.base + path, data=data, method=method,
                          headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
        with urlopen(request, timeout=8) as response:
            return json.load(response)

    def register(self, schema=None):
        self.request(f"/config/{SUBJECT}", "PUT", {"compatibility": "BACKWARD_TRANSITIVE"})
        # Registration is rejected by the registry when any older schema cannot be read.
        return self.request(f"/subjects/{SUBJECT}/versions", "POST", {
            "schema": json.dumps(self.schema if schema is None else schema),
            "schemaType": "AVRO",
        })["id"]

    def encode(self, event, schema_id):
        from fastavro import schemaless_writer

        output = io.BytesIO()
        output.write(struct.pack(">BI", 0, schema_id))
        schemaless_writer(output, self.reader, event)
        return output.getvalue()

    def decode(self, value):
        from fastavro import parse_schema, schemaless_reader
        from fastavro._read_common import SchemaResolutionError

        if value is None or len(value) < 5 or value[0] != 0:
            raise ValueError("invalid Schema Registry frame")
        schema_id = int.from_bytes(value[1:5], "big")
        if schema_id not in self.writers:
            try:
                entry = self.request(f"/schemas/ids/{schema_id}")
            except HTTPError as error:
                if error.code == 404:
                    raise ValueError(f"unknown schema ID {schema_id}") from error
                raise
            self.writers[schema_id] = parse_schema(json.loads(entry["schema"]))
        buffer = io.BytesIO(value[5:])
        try:
            result = schemaless_reader(buffer, self.writers[schema_id], self.reader)
        except SchemaResolutionError as error:
            raise ValueError("Avro frame does not match the event envelope") from error
        if buffer.read(1):
            raise ValueError("unexpected trailing Avro data")
        return result


class Publisher:
    def __init__(self):
        from confluent_kafka import Producer

        self.producer = Producer({"bootstrap.servers": bootstrap_servers(), **PRODUCER_CONFIG})

    def send(self, records):
        errors = []

        def delivered(error, _message):
            if error is not None:
                errors.append(error)

        for topic, key, value, partition in records:
            self.producer.produce(topic, key=key, value=value, partition=partition, on_delivery=delivered)
        outstanding = self.producer.flush(16)
        if outstanding or errors:
            raise RuntimeError(f"Broker did not acknowledge the batch: {outstanding=} {errors=}")


def fixture_barrier(cutoff):
    if os.environ.get("STREAM_FIXTURES") != "1":
        raise RuntimeError("Fixture controls require STREAM_FIXTURES=1")
    Publisher().send((TOPIC, CONTROL_KEY, json.dumps({"barrier": cutoff}).encode(), p)
                     for p in range(PARTITIONS))


def validate_registry():
    registry = Registry()
    registry.register(json.loads(SCHEMA.with_name("event-v1.0.avsc").read_text()))
    registry.register()
    invalid = {**registry.schema, "fields": [*registry.schema["fields"], {"name": "required", "type": "string"}]}
    try:
        registry.register(invalid)
    except HTTPError as error:
        if error.code == 409:
            return
        raise
    raise RuntimeError("Registry accepted a breaking change")


if __name__ == "__main__":
    import sys

    if sys.argv[1:] == ["registry-test"]:
        validate_registry()
    elif len(sys.argv) == 3 and sys.argv[1] == "barrier":
        fixture_barrier(int(sys.argv[2]))
    else:
        raise SystemExit("usage: broker.py registry-test | barrier CUTOFF_MS")
