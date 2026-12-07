#!/usr/bin/env python3
"""Opt-in Bronze arrival watcher. Never started by Compose or make up."""
import argparse
import fcntl
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger('bronze-watcher')
COMMAND = ['docker', 'compose', '--profile', 'batch', 'run', '--rm',
           'spark-etl', '--storage', 'iceberg', '--step', 'all']


def poll(args):
    # All cooperating schedulers use the same lock, including make offline-pipeline.
    with args.lock_file.open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            LOG.info('locked: Spark already running; skipping')
            return
        state = (json.loads(args.state_file.read_text()) if args.state_file.exists()
                 else {'bronze_dir': str(args.bronze_dir), 'files': {}})
        if state['bronze_dir'] != str(args.bronze_dir) or not isinstance(state['files'], dict):
            raise ValueError('State belongs to a different Bronze directory or is invalid')
        files = {}
        for path in sorted(args.bronze_dir.glob('ingest_date=*/*.jsonl')):
            stat = path.stat()
            if path.is_file() and stat.st_size:
                files[str(path.relative_to(args.bronze_dir))] = [stat.st_size, stat.st_mtime_ns]
        pending = {name: stamp for name, stamp in files.items() if state['files'].get(name) != stamp}
        if not pending:
            LOG.info('idle: no unprocessed Bronze files')
            return
        size = sum(stamp[0] for stamp in pending.values())
        age = max(0, time.time() - min(stamp[1] for stamp in pending.values()) / 1e9)
        if size < args.min_bytes and age < args.max_age_seconds:
            LOG.info('waiting: files=%d bytes=%d oldest_seconds=%.1f', len(pending), size, age)
            return
        if shutil.disk_usage('/').free < 4608 * 1024 ** 2:
            raise RuntimeError('Spark requires at least 4608 MiB free on /')
        if not args.dry_run:
            active = subprocess.run(['docker', 'ps', '--filter',
                                     'label=com.docker.compose.service=spark-etl', '--format', '{{.ID}}'],
                                    cwd=ROOT, check=True, capture_output=True, text=True)
            if active.stdout.strip():
                LOG.info('locked: existing Spark container still active; skipping')
                return
        LOG.info('trigger%s: files=%d bytes=%d oldest_seconds=%.1f command=%s',
                 ' dry-run' if args.dry_run else '', len(pending), size, age, ' '.join(COMMAND))
        if not args.dry_run:
            subprocess.run(COMMAND, cwd=ROOT, check=True)
        processed = files
        if not args.dry_run:
            generation = json.loads((args.bronze_dir.parent / 'iceberg/generation.json').read_text())
            checkpoint = generation['checkpoint']
            if not isinstance(checkpoint, dict) or any(not isinstance(v, dict) for v in checkpoint.values()):
                raise ValueError('Invalid published Bronze checkpoint')
            processed = {name: stamp for name, stamp in files.items() if state['files'].get(name) == stamp}
            for name, stamp in pending.items():
                committed = checkpoint.get('bronze/' + name, {})
                if not committed.get('sha256'):
                    continue
                path = args.bronze_dir / name
                try:
                    digest = hashlib.sha256()
                    with path.open('rb') as bronze:
                        for chunk in iter(lambda: bronze.read(1024 * 1024), b''):
                            digest.update(chunk)
                    stat = path.stat()
                except FileNotFoundError:
                    continue
                # A successful scoped run may not consume every file present before launch.
                if [stat.st_size, stat.st_mtime_ns] == stamp and digest.hexdigest() == committed['sha256']:
                    processed[name] = stamp
            LOG.info('acknowledged=%d pending=%d', len(processed), len(files) - len(processed))
        # Snapshot before launch: arrivals/changes during Spark remain pending on the next poll.
        args.state_file.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(prefix='.bronze-watcher-', dir=args.state_file.parent)
        try:
            with os.fdopen(fd, 'w') as stream:
                json.dump({'bronze_dir': str(args.bronze_dir), 'files': processed}, stream, sort_keys=True)
                stream.write('\n')
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, args.state_file)
        finally:
            Path(name).unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bronze-dir', type=Path,
                        default=Path(os.environ.get('LAKE_DIR', ROOT / 'data/lake')) / 'bronze')
    parser.add_argument('--state-file', type=Path, default=ROOT / 'data/state/bronze_watcher_state.json')
    parser.add_argument('--lock-file', type=Path, default=Path('/tmp/clickstream-spark-etl.lock'))
    parser.add_argument('--interval-seconds', type=float, default=60)
    parser.add_argument('--min-bytes', type=int, default=33554432)
    parser.add_argument('--max-age-seconds', type=float, default=1800)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    for key in ('interval_seconds', 'min_bytes', 'max_age_seconds'):
        value = getattr(args, key)
        if not math.isfinite(value) or value <= 0:
            parser.error(f'--{key.replace("_", "-")} must be finite and positive')
    args.bronze_dir = args.bronze_dir.resolve()
    args.state_file = args.state_file.resolve()
    if args.dry_run:
        args.state_file = Path(str(args.state_file) + '.dry-run')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s',
                        handlers=[logging.StreamHandler(sys.stdout)])
    try:
        while True:
            try:
                poll(args)
            except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as error:
                LOG.error('%s', error)
                if args.once:
                    return 1
            if args.once:
                return 0
            time.sleep(args.interval_seconds)
    except KeyboardInterrupt:
        return 0


if __name__ == '__main__':
    raise SystemExit(main())
