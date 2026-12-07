"""Exercise the opt-in watcher CLI without Docker or background services."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / 'scripts/bronze_watcher.py'


class BronzeWatcherTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.bronze = self.root / 'bronze'
        self.bronze.mkdir()
        self.state = self.root / 'state.json'
        self.lock = self.root / 'spark.lock'

    def file(self, name='batch.jsonl', size=16, age=0):
        path = self.bronze / 'ingest_date=2026-12-07' / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b'x' * size)
        stamp = time.time() - age
        os.utime(path, (stamp, stamp))
        return path

    def run_once(self, *args, dry=True, env=None):
        return subprocess.run([sys.executable, str(SCRIPT), '--bronze-dir', str(self.bronze),
                               '--state-file', str(self.state), '--lock-file', str(self.lock),
                               '--once', *(['--dry-run'] if dry else []), *args],
                              capture_output=True, text=True, env=env)

    def test_size_threshold_and_persistent_simulation_do_not_consume_real_work(self):
        self.file(size=32)
        run = self.run_once('--min-bytes', '32')
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn('trigger', run.stdout)
        self.assertIn('idle', self.run_once('--min-bytes', '32').stdout)
        self.assertFalse(self.state.exists())
        self.assertTrue(Path(str(self.state) + '.dry-run').exists())

    def test_age_threshold_only_applies_to_pending_files(self):
        self.file(size=1, age=1801)
        self.assertIn('trigger', self.run_once().stdout)
        self.file('new.jsonl', size=1)
        self.assertIn('waiting', self.run_once().stdout)

    def test_below_threshold_and_partial_files_do_not_trigger(self):
        self.file(size=1)
        self.file('partial.jsonl.tmp', size=50_000_000, age=2000)
        self.assertIn('waiting', self.run_once().stdout)

    def test_lock_contention_skips_without_updating_state(self):
        self.file(size=40)
        with self.lock.open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            run = self.run_once('--min-bytes', '32')
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn('locked', run.stdout)
        self.assertFalse(Path(str(self.state) + '.dry-run').exists())

    def test_changed_file_triggers_again(self):
        self.file(size=32)
        self.assertIn('trigger', self.run_once('--min-bytes', '32').stdout)
        self.file(size=33)
        self.assertIn('trigger', self.run_once('--min-bytes', '32').stdout)

    def test_failed_spark_preserves_state_and_success_records_only_scanned_files(self):
        self.file(size=32)
        binary = self.root / 'docker'
        binary.write_text('#!/bin/sh\nexit 7\n')
        binary.chmod(0o755)
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ['PATH'])
        run = self.run_once('--min-bytes', '32', dry=False, env=env)
        self.assertNotEqual(run.returncode, 0)
        self.assertFalse(self.state.exists())
        late = self.bronze / 'ingest_date=2026-12-07/late.jsonl'
        generation = self.root / 'iceberg/generation.json'
        generation.parent.mkdir()
        generation.write_text(json.dumps({'checkpoint': {
            'bronze/ingest_date=2026-12-07/batch.jsonl': {
                'sha256': hashlib.sha256(b'x' * 32).hexdigest()}}}))
        binary.write_text('#!/bin/sh\nif [ "$1" != ps ]; then printf new > "' + str(late) + '"; fi\nexit 0\n')
        run = self.run_once('--min-bytes', '32', dry=False, env=env)
        self.assertEqual(run.returncode, 0, run.stderr)
        processed = json.loads(self.state.read_text())['files']
        self.assertEqual(list(processed), ['ingest_date=2026-12-07/batch.jsonl'])
        self.assertIn('trigger', self.run_once('--min-bytes', '1', dry=False, env=env).stdout)

    def test_invalid_arguments_and_corrupt_state_fail_closed(self):
        self.assertNotEqual(self.run_once('--interval-seconds', '0').returncode, 0)
        Path(str(self.state) + '.dry-run').write_text('{broken')
        self.assertNotEqual(self.run_once().returncode, 0)

    def test_existing_unwrapped_spark_container_is_not_stacked(self):
        self.file(size=32)
        binary = self.root / 'docker'
        binary.write_text('#!/bin/sh\nif [ "$1" = ps ]; then echo active-spark; else exit 99; fi\n')
        binary.chmod(0o755)
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ['PATH'])
        run = self.run_once('--min-bytes', '32', dry=False, env=env)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn('locked', run.stdout)
        self.assertNotIn('trigger', run.stdout)
        self.assertFalse(self.state.exists())

    def test_success_does_not_acknowledge_files_outside_committed_checkpoint(self):
        self.file(size=32)
        self.file('not-committed-yet.jsonl', size=32)
        generation = self.root / 'iceberg/generation.json'
        generation.parent.mkdir()
        import hashlib
        generation.write_text(json.dumps({'checkpoint': {
            'bronze/ingest_date=2026-12-07/batch.jsonl': {
                'sha256': hashlib.sha256(b'x' * 32).hexdigest()}}}))
        binary = self.root / 'docker'
        binary.write_text('#!/bin/sh\nexit 0\n')
        binary.chmod(0o755)
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ['PATH'],
                   INGEST_DATE='2026-12-07')
        run = self.run_once('--min-bytes', '32', dry=False, env=env)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(list(json.loads(self.state.read_text())['files']),
                         ['ingest_date=2026-12-07/batch.jsonl'])
        self.assertIn('trigger', self.run_once('--min-bytes', '32', dry=False, env=env).stdout)

    def test_missing_publication_and_wrong_digest_never_consume_pending_files(self):
        self.file(size=32)
        binary = self.root / 'docker'
        binary.write_text('#!/bin/sh\nexit 0\n')
        binary.chmod(0o755)
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ['PATH'])
        self.assertNotEqual(self.run_once('--min-bytes', '32', dry=False, env=env).returncode, 0)
        self.assertFalse(self.state.exists())
        generation = self.root / 'iceberg/generation.json'
        generation.parent.mkdir()
        generation.write_text(json.dumps({'checkpoint': {
            'bronze/ingest_date=2026-12-07/batch.jsonl': {'sha256': '0' * 64}}}))
        run = self.run_once('--min-bytes', '32', dry=False, env=env)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(json.loads(self.state.read_text())['files'], {})

    def test_changed_during_spark_stays_pending_even_when_new_content_is_published(self):
        path = self.file(size=32)
        generation = self.root / 'iceberg/generation.json'
        generation.parent.mkdir()
        generation.write_text(json.dumps({'checkpoint': {
            'bronze/ingest_date=2026-12-07/batch.jsonl': {
                'sha256': hashlib.sha256(b'changed').hexdigest()}}}))
        binary = self.root / 'docker'
        binary.write_text('#!/bin/sh\nif [ "$1" != ps ]; then printf changed > "' + str(path) + '"; fi\n')
        binary.chmod(0o755)
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ['PATH'])
        run = self.run_once('--min-bytes', '32', dry=False, env=env)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(json.loads(self.state.read_text())['files'], {})
