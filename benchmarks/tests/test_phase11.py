from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from streaming_preflight import DISK_MIN, RAM_MIN, check


class StreamingPreflightTest(unittest.TestCase):
    def run_check(self, free, ram, root="/"):
        with patch("streaming_preflight.shutil.disk_usage", return_value=SimpleNamespace(free=free)), \
                patch("streaming_preflight.available_ram", return_value=ram), \
                patch("streaming_preflight.docker_root", return_value=root) as docker:
            return check(Path("/tmp"), Path("/")), docker

    def test_equal_decimal_disk_limit_defers_without_daemon_probe(self):
        (ready, reason), docker = self.run_check(DISK_MIN, RAM_MIN)
        self.assertFalse(ready)
        self.assertIn("DEFERRED", reason)
        docker.assert_not_called()

    def test_ram_threshold_and_docker_access(self):
        self.assertFalse(self.run_check(DISK_MIN + 1, RAM_MIN - 1)[0][0])
        with patch("streaming_preflight.docker_root", side_effect=OSError("unavailable")):
            self.assertFalse(check(Path("/tmp"))[0])
        self.assertTrue(self.run_check(DISK_MIN + 1, RAM_MIN)[0][0])

    def test_docker_lake_and_root_must_each_meet_disk_minimum(self):
        for limited in ("/", "/tmp", "/dev"):
            with self.subTest(limited=limited), \
                    patch("streaming_preflight.shutil.disk_usage",
                          side_effect=lambda path: SimpleNamespace(free=DISK_MIN + (path != Path(limited)))), \
                    patch("streaming_preflight.available_ram", return_value=RAM_MIN), \
                    patch("streaming_preflight.docker_root", return_value="/dev"):
                self.assertFalse(check(Path("/tmp"), Path("/"))[0])

    def test_streaming_suite_default_phase_hits_gate_before_fixture_or_docker(self):
        from collect_core import main

        with patch("collect_core.check_streaming", return_value=(False, "DEFERRED Phase 11")) as gate, \
                patch("collect_core.fixture", side_effect=AssertionError("fixture should not be read")), \
                patch("collect_core.shell", side_effect=AssertionError("no Docker calls")):
            self.assertEqual(main(["--release", "paired", "--suite", "streaming", "--fixture", "missing",
                                   "--out", "/tmp/phase11-missing-evidence"]), 2)
        gate.assert_called_once()
