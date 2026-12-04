import sys
from datetime import datetime, timezone
from pathlib import Path
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bridge import deliver_changes
from contract import envelope, projection
from worker import commit_batch


class StreamingTest(unittest.TestCase):
    def test_timestamp_bounds_and_unique_checkout_products(self):
        instant = datetime(2026, 1, 1, tzinfo=timezone.utc)
        raw = dict(event_id="evt_fixture_01", schema_version="1.0", session_id="s1",
                   user_id="u1", source="simulator", event_type="checkout_completed",
                   payload={"items": [{"product_id": "p2"}, {"product_id": "p1"}, {"product_id": "p1"}]},
                   event_timestamp=instant, ingested_at=instant)
        event = envelope(raw)
        self.assertEqual(projection(event), (["p1", "p2"], 5))
        for version in ("2.0", "1.x"):
            with self.subTest(version=version), self.assertRaises(ValueError):
                envelope({**raw, "schema_version": version})

    def test_crash_before_broker_ack_never_checkpoints(self):
        publish = Mock(side_effect=RuntimeError("delivery failed"))
        checkpoint = Mock()
        changes = [{"_id": {"token": 1}}]
        with self.assertRaisesRegex(RuntimeError, "delivery failed"):
            deliver_changes(changes, publish, checkpoint)
        checkpoint.assert_not_called()
        publish.side_effect = None
        deliver_changes(changes, publish, checkpoint)
        checkpoint.assert_called_once_with({"token": 1})

    def test_crash_after_ack_republishes_before_advancing_token(self):
        operations = []
        changes = [{"_id": {"token": 4}}]

        def crash(token):
            raise SystemExit("killed after broker ack")

        with self.assertRaises(SystemExit):
            deliver_changes(changes, lambda rows: operations.extend(rows), crash)
        checkpoint = Mock()
        deliver_changes(changes, lambda rows: operations.extend(rows), checkpoint)
        self.assertEqual(operations, changes * 2)
        checkpoint.assert_called_once_with({"token": 4})

    def test_offsets_commit_only_after_durable_state(self):
        consumer = Mock()
        consumer.commit.return_value = []
        durable = Mock(side_effect=TimeoutError)
        with self.assertRaises(TimeoutError):
            commit_batch(consumer, durable, ["record"], ["offset"])
        consumer.commit.assert_not_called()
        durable.side_effect = None
        commit_batch(consumer, durable, ["record"], ["offset"])
        consumer.commit.assert_called_once_with(offsets=["offset"], asynchronous=False)

    def test_schema_reads_v1_and_compatible_additions_but_rejects_required_fields(self):
        import io
        import json

        from fastavro import parse_schema, schemaless_reader, schemaless_writer
        from fastavro._read_common import SchemaResolutionError

        from broker import Registry

        registry = Registry()
        original = json.loads(Path(__file__).parents[1].joinpath("schemas/event-v1.0.avsc").read_text())
        fields = registry.schema["fields"]
        extra = {"name": "campaign", "type": ["null", "string"], "default": None}
        previous = parse_schema(original)
        record = {field["name"]: 0 if field["type"] == "long" else "fixture"
                  for field in original["fields"] if isinstance(field["type"], str)}

        def resolve(reader):
            frame = io.BytesIO()
            schemaless_writer(frame, previous, record)
            frame.seek(0)
            return schemaless_reader(frame, previous, parse_schema(reader))

        self.assertEqual(resolve(registry.schema)["session_id"], "fixture")
        self.assertIsNone(resolve({**registry.schema, "fields": [*fields, extra]})["campaign"])
        with self.assertRaises(SchemaResolutionError):
            resolve({**registry.schema, "fields": [*fields, {"name": "required", "type": "string"}]})

    def test_process_exit_before_and_after_ack_replays_from_saved_offset(self):
        import json
        import os
        from tempfile import TemporaryDirectory

        changes = [{"_id": 1}]
        for after_ack in (False, True):
            with self.subTest(after_ack=after_ack), TemporaryDirectory() as tmp:
                broker, checkpoint = Path(tmp) / "broker.jsonl", Path(tmp) / "resume-token"
                pid = os.fork()
                if pid == 0:
                    def publish(rows):
                        if not after_ack:
                            os._exit(91)
                        with broker.open("a") as output:
                            output.write(json.dumps(rows[0]) + "\n")
                            output.flush()
                            os.fsync(output.fileno())

                    deliver_changes(changes, publish, lambda _token: os._exit(91))
                    os._exit(1)
                self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 91)
                self.assertFalse(checkpoint.exists())
                self.assertEqual(broker.exists(), after_ack)
                with broker.open("a") as output:
                    deliver_changes(changes, lambda rows: output.write(json.dumps(rows[0]) + "\n"),
                                    lambda token: checkpoint.write_text(str(token)))
                self.assertEqual(checkpoint.read_text(), "1")
                self.assertEqual(len(broker.read_text().splitlines()), 1 + int(after_ack))
