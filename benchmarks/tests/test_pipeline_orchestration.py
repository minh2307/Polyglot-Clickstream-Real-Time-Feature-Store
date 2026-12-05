"""Unit and smoke tests for Makefile, root pyproject.toml, and scripts/pipeline.sh."""

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import tomllib
import unittest


ROOT = Path(__file__).resolve().parents[2]
PIPELINE_SH = ROOT / "scripts" / "pipeline.sh"


class PipelineOrchestrationTests(unittest.TestCase):
    def test_offline_requires_label_cutoff_before_starting_containers(self) -> None:
        env = dict(os.environ, LABEL_THROUGH="")
        proc = subprocess.run(
            ["bash", str(PIPELINE_SH), "offline"], cwd=ROOT, env=env,
            capture_output=True, text=True,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("--label-through", proc.stderr)
        self.assertNotIn("[1/5]", proc.stdout)

    def test_root_pyproject_and_makefile_targets(self) -> None:
        pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        pytest_cfg = pyproject["tool"]["pytest"]["ini_options"]
        self.assertEqual(pytest_cfg["cache_dir"], "/tmp/pytest_cache")
        self.assertIn("benchmarks/tests", pytest_cfg["testpaths"])
        ruff_cfg = pyproject["tool"]["ruff"]
        self.assertEqual(ruff_cfg["target-version"], "py311")
        self.assertEqual(ruff_cfg["line-length"], 100)
        self.assertEqual(pyproject["tool"]["ruff"]["lint"]["select"], ["E", "F", "I", "UP"])

        dry = subprocess.run(
            ["make", "-n", "up", "offline-pipeline", "dlq-check", "test"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn("scripts/pipeline.sh up", dry.stdout)
        self.assertIn("scripts/pipeline.sh offline", dry.stdout)
        self.assertIn("scripts/pipeline.sh dlq-check", dry.stdout)
        self.assertIn("scripts/run_regression_suite.sh", dry.stdout)

    def test_dlq_check_handles_uninitialized_lake_gracefully(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            proc = subprocess.run(
                ["bash", str(PIPELINE_SH), "dlq-check", "--lake-dir", tmp, "--skip-mongo"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertIn("Unified DLQ & Quarantine Report", proc.stdout)
            self.assertIn("NOT_INITIALIZED", proc.stdout)
            self.assertIn("SKIPPED", proc.stdout)

    def test_dlq_check_reports_quarantine_counts_and_unreplayed_breakdown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lake = Path(tmp)
            iceberg = lake / "iceberg"
            iceberg.mkdir(parents=True)
            (iceberg / "generation.json").write_text(
                json.dumps({"generation": 2, "replayed": [["q1", "1.0"]]}),
                encoding="utf-8",
            )
            q_db = iceberg / "quarantine.sqlite3"
            with sqlite3.connect(q_db) as conn:
                conn.execute(
                    """
                    CREATE TABLE quarantine (
                        quarantine_id TEXT PRIMARY KEY,
                        event_id TEXT,
                        source_uri TEXT NOT NULL,
                        source_offset INTEGER NOT NULL,
                        reason_code TEXT NOT NULL,
                        contract_version TEXT NOT NULL,
                        raw_sha256 TEXT NOT NULL,
                        quarantined_at TEXT NOT NULL,
                        raw BLOB NOT NULL,
                        archive_verified INTEGER NOT NULL
                    )
                    """
                )
                rows = [
                    ("q1", "e1", "bronze/a.jsonl", 0, "INVALID_MONEY", "1.0", "0" * 64, "2026-12-05T10:00:00Z", b"{}", 1),
                    ("q2", "e2", "bronze/a.jsonl", 10, "INVALID_TIMESTAMP", "1.0", "1" * 64, "2026-12-05T10:05:00Z", b"{}", 1),
                    ("q3", "e3", "bronze/a.jsonl", 20, "INVALID_TIMESTAMP", "1.0", "2" * 64, "2026-12-05T10:06:00Z", b"{}", 1),
                ]
                conn.executemany("INSERT INTO quarantine VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
                conn.commit()

            proc = subprocess.run(
                ["bash", str(PIPELINE_SH), "dlq-check", "--lake-dir", str(lake), "--skip-mongo"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertIn("Spark Iceberg quarantine", proc.stdout)
            self.assertIn("2026-12-05T10:06:00Z", proc.stdout)
            self.assertIn("INVALID_TIMESTAMP: 2", proc.stdout)
            self.assertIn("INVALID_MONEY: 1", proc.stdout)
            self.assertIn("spark-etl dlq-replay", proc.stdout)

    def test_offline_helpers_validate_snapshot_and_dataset_sha256(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            lake = root / "lake"
            meta = lake / "iceberg" / "warehouse" / "clickstream" / "events" / "metadata"
            meta.mkdir(parents=True)
            (meta / "v1.metadata.json").write_text("{}", encoding="utf-8")
            (lake / "iceberg" / "generation.json").write_text(
                json.dumps(
                    {
                        "generation": 3,
                        "tables": {
                            "events": {
                                "snapshot_id": 987654321,
                                "metadata_path": "warehouse/clickstream/events/metadata/v1.metadata.json",
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            pit = root / "pit.jsonl"
            pit.write_bytes(b'{"anchor_event_id":"a1"}\n')
            pit_sha = hashlib.sha256(pit.read_bytes()).hexdigest()
            pit.with_name("pit.jsonl.manifest.json").write_text(
                json.dumps({"snapshot_id": 987654321, "dataset_sha256": pit_sha}),
                encoding="utf-8",
            )

            cmd = (
                f'source "{PIPELINE_SH}" >/dev/null 2>&1 || true; '
                'true'
            )
            # Invoke functions via bash sourcing while overriding main guard or testing helper directly:
            script = f"""
set -euo pipefail
source <(sed 's/^main "\\$@"$/true/' "{PIPELINE_SH}")
meta_out="$(validate_generation_snapshot "{lake}")"
test "$meta_out" = $'3\\t987654321'
sha_out="$(verify_pit_manifest "{pit}" "987654321")"
test "$sha_out" = "{pit_sha}"
"""
            subprocess.run(["bash", "-c", script], cwd=ROOT, check=True)

            # Corrupt manifest SHA-256 and confirm fail-closed behavior
            pit.with_name("pit.jsonl.manifest.json").write_text(
                json.dumps({"snapshot_id": 987654321, "dataset_sha256": "bad"}),
                encoding="utf-8",
            )
            fail_script = f"""
set -euo pipefail
source <(sed 's/^main "\\$@"$/true/' "{PIPELINE_SH}")
verify_pit_manifest "{pit}" "987654321"
"""
            res = subprocess.run(["bash", "-c", fail_script], cwd=ROOT, capture_output=True, text=True)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("SHA-256 verification failed", res.stderr)


if __name__ == "__main__":
    unittest.main()
