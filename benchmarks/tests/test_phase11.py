from pathlib import Path
import os
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from streaming_preflight import DISK_MIN, RAM_MIN, check

ROOT = Path(__file__).resolve().parents[2]


class StreamingCiScriptTest(unittest.TestCase):
    def run_script(self, gate=0, smoke=0, startup=0):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            # Fake executables exercise shell orchestration without contacting Docker.
            for name, body in {
                "python3": '''#!/bin/bash
if [[ "$*" == *streaming_preflight.py* ]]; then
  echo "preflight"; exit "$TEST_GATE"
fi
echo "Traceback smoke sentinel" >&2
exit "$TEST_SMOKE"
''',
                "docker": '''#!/bin/bash
echo "docker $*" >&2
if [[ "$*" == *"--wait-timeout 120"* ]]; then exit "$TEST_START"; fi
if [[ "$*" == *"port ingestion-serving-api"* ]]; then echo "127.0.0.1:18080"; fi
''',
            }.items():
                executable = root / name
                executable.write_text(body)
                executable.chmod(0o755)
            return subprocess.run(["bash", str(ROOT / "scripts/verify_streaming_v2.sh")],
                                  env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                                       "TEST_GATE": str(gate), "TEST_SMOKE": str(smoke),
                                       "TEST_START": str(startup)},
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=10)

    def test_deferred_never_contacts_docker(self):
        result = self.run_script(gate=2)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotIn("docker ", result.stdout)

    def test_initializes_before_probes_and_preserves_smoke_failure_before_teardown(self):
        result = self.run_script(smoke=9)
        self.assertEqual(result.returncode, 9, result.stdout)
        output = result.stdout
        self.assertLess(output.index("--exit-code-from mongo-init"), output.index("python readiness.py"))
        self.assertLess(output.index("python readiness.py"), output.index("--wait-timeout 150"))
        self.assertLess(output.index("Traceback smoke sentinel"), output.index("Failure diagnostics"))
        self.assertLess(output.index("FAILED exit=9"), output.index("down --volumes"))

    def test_startup_failure_precedes_bounded_streaming_logs_and_teardown(self):
        result = self.run_script(startup=1)
        self.assertEqual(result.returncode, 1, result.stdout)
        output = result.stdout
        logs = "logs --no-color --tail 80 redpanda streaming-redis streaming-bridge streaming-worker"
        self.assertLess(output.index("FAILED exit=1"), output.index(logs))
        self.assertLess(output.index(logs), output.index("down --volumes"))
        self.assertNotIn("--exit-code-from mongo-init", output)
        self.assertNotIn("Traceback smoke sentinel", output)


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
