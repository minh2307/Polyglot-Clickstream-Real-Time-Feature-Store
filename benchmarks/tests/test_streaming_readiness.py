"""Transient TCP resets must not bypass the streaming smoke readiness wait."""

import importlib.util
import io
from pathlib import Path
import unittest
from unittest.mock import patch


class StreamingReadinessTests(unittest.TestCase):
    def test_connection_reset_is_retried_before_smoke_continues(self):
        path = Path(__file__).resolve().parents[2] / "services/streaming-v2/tests/container_smoke.py"
        spec = importlib.util.spec_from_file_location("streaming_container_smoke", path)
        smoke = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(smoke)
        response = io.BytesIO(b'{"granularity":"5m_bucket_13_approx"}')
        response.status = 200

        class ReadinessReached(Exception):
            pass

        with patch.object(smoke, "urlopen", side_effect=[ConnectionResetError("startup"), response,
                                                       ReadinessReached()]) as request, \
                patch.object(smoke, "sleep") as sleep:
            with self.assertRaises(ReadinessReached):
                smoke.main("http://127.0.0.1:1")
        self.assertEqual(request.call_count, 3)
        sleep.assert_called_once_with(1)
