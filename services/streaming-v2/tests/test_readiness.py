import sys
from pathlib import Path
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from readiness import wait_for


class ReadinessTest(unittest.TestCase):
    def test_retries_transient_error_until_ready(self):
        results = iter([ConnectionError("starting"), False, True])

        def probe():
            result = next(results)
            if isinstance(result, Exception):
                raise result
            return result

        with patch("readiness.sleep"), patch("readiness.monotonic", side_effect=range(5)):
            wait_for("registry", probe, seconds=5)
        self.assertEqual(list(results), [])

    def test_timeout_names_dependency_and_last_error(self):
        def probe():
            raise ConnectionError("connection refused")

        with patch("readiness.sleep"), patch("readiness.monotonic", side_effect=[0, 1, 3]):
            with self.assertRaisesRegex(RuntimeError, "Schema Registry.*ConnectionError: connection refused"):
                wait_for("Schema Registry", probe, seconds=2)
