import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest


ROOT = Path(__file__).resolve().parents[2]


class RegressionGroupTests(unittest.TestCase):
    def run_group(self, group=None, fail_image=""):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / "commands.log"
            for name, body in {
                "docker": '''#!/bin/bash
echo "docker $*" >> "$TEST_COMMANDS"
if [[ -n "$FAIL_IMAGE" && "$*" == *"$FAIL_IMAGE"* ]]; then exit 23; fi
if [[ "$*" == *"redis-cli PING"* ]]; then echo PONG; fi
if [[ "$*" == "port "* ]]; then echo 127.0.0.1:16379; fi
if [[ "$*" == "run --rm -d "* ]]; then echo fake-redis; fi
''',
                "python3": '''#!/bin/bash
echo "python3 $*" >> "$TEST_COMMANDS"
if [[ "$*" == *streaming_preflight.py* ]]; then exit 2; fi
''',
                "df": '''#!/bin/bash
echo "Filesystem 1024-blocks Used Available Capacity Mounted"
echo "/dev/test 20000000 0 20000000 0% /"
''',
            }.items():
                executable = root / name
                executable.write_text(body)
                executable.chmod(0o755)
            result = subprocess.run(
                ["bash", str(ROOT / "scripts/run_regression_suite.sh"), *([] if group is None else [group])],
                env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "TEST_COMMANDS": str(log),
                     "FAIL_IMAGE": fail_image, "RUN_PHASE10_CHAOS": "1", "RUN_PHASE11_TESTS": "1",
                     "PHASE11_PYTHON": "python3"},
                capture_output=True, text=True, timeout=10,
            )
            return result, log.read_text() if log.exists() else ""

    def test_groups_run_only_their_images_and_keep_snapshot_parity_after_spark(self):
        images = {
            "online": ("maven:", "polyglot-cdc-consumers:"),
            "lake": ("polyglot-spark-etl:", "polyglot-duckdb-analytics:"),
            "ml": ("polyglot-simulator:", "polyglot-ml-inference:", "polyglot-ml-training:"),
        }
        for group, required in images.items():
            with self.subTest(group=group):
                result, commands = self.run_group(group)
                self.assertEqual(result.returncode, 0, result.stderr)
                for image in required:
                    self.assertIn(image, commands)
                for other, excluded in images.items():
                    if other != group:
                        for image in excluded:
                            self.assertNotIn(image, commands)
                self.assertEqual("chaos.py" in commands, group == "online")
                self.assertEqual("services/streaming-v2/tests" in commands, group == "online")
                if group == "lake":
                    self.assertLess(commands.rindex("polyglot-spark-etl:"), commands.index("tests/phase8_snapshots.py"))

    def test_no_argument_still_runs_every_suite(self):
        result, commands = self.run_group()
        self.assertEqual(result.returncode, 0, result.stderr)
        for image in ("maven:", "polyglot-cdc-consumers:", "polyglot-spark-etl:",
                      "polyglot-duckdb-analytics:", "polyglot-simulator:", "polyglot-ml-training:"):
            self.assertIn(image, commands)
        self.assertIn("unittest discover -s benchmarks/tests", commands)
        self.assertIn("chaos.py", commands)
        self.assertIn("services/streaming-v2/tests", commands)

    def test_bad_group_fails_before_contacting_docker(self):
        result, commands = self.run_group("typo")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertEqual(commands, "")

    def test_test_failure_keeps_exit_status_and_runs_cleanup(self):
        result, commands = self.run_group("ml", fail_image="polyglot-ml-training:")
        self.assertEqual(result.returncode, 23, result.stdout + result.stderr)
        self.assertIn("down --volumes --remove-orphans", commands)
        self.assertNotIn("REGRESSION SUITES PASSED", result.stdout)
