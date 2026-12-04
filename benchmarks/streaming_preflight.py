"""Shared, read-only Phase 11 gate. A defer exits 2 without touching benchmark evidence."""

import argparse
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
DISK_MIN = 20_000_000_000
RAM_MIN = 8 * 1024**3


def available_ram():
    match = re.search(r"(?m)^MemAvailable:\s+(\d+)\s+kB$", Path("/proc/meminfo").read_text())
    if match is None:
        raise ValueError("MemAvailable is unavailable")
    return int(match[1]) * 1024


def docker_root():
    endpoint = os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    if not endpoint:
        endpoint = subprocess.check_output(["docker", "context", "inspect", "--format",
                                            "{{.Endpoints.docker.Host}}"], text=True, timeout=8).strip()
    if not endpoint.startswith("unix://"):
        raise ValueError("Docker storage must be inspectable on this host")
    root = subprocess.check_output(["docker", "info", "--format", "{{.DockerRootDir}}"],
                                   text=True, timeout=8).strip()
    if not Path(root).is_absolute():
        raise ValueError("Docker did not report a storage root")
    return root


def existing_parent(path):
    for candidate in (path, *path.parents):
        try:
            candidate.stat()
            return candidate
        except FileNotFoundError:
            continue
    raise FileNotFoundError(path)


def check(lake, *paths):
    try:
        reasons = []
        for path in dict.fromkeys((Path("/"), lake, *paths)):
            free = shutil.disk_usage(existing_parent(path)).free
            if free <= DISK_MIN:
                reasons.append(f"{path} free={free} bytes (need > {DISK_MIN})")
        ram = available_ram()
        if ram < RAM_MIN:
            reasons.append(f"available RAM={ram} bytes (need >= {RAM_MIN})")
        if not reasons:
            root = Path(docker_root())
            try:
                free = shutil.disk_usage(root).free
            except PermissionError:
                # The daemon path itself can be inaccessible even when its mount is observable.
                mount = subprocess.check_output(
                    ["findmnt", "--kernel", "--raw", "--noheadings", "--output", "TARGET"],
                    text=True, timeout=8).splitlines()
                actual = next(path for path in (root, *root.parents) if str(path) in mount)
                free = shutil.disk_usage(actual).free
            if free <= DISK_MIN:
                reasons.append(f"Docker root {root} free={free} bytes (need > {DISK_MIN})")
        if reasons:
            return False, "DEFERRED Phase 11 | " + " | ".join(reasons)
        return True, "READY Phase 11 | disk and RAM preflight passed"
    except (OSError, ValueError, StopIteration, subprocess.SubprocessError) as error:
        return False, f"DEFERRED Phase 11 | headroom could not be verified ({error})"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", type=Path, default=ROOT / "data/lake")
    parser.add_argument("--scratch", type=Path, default=ROOT / "benchmarks/raw")
    args = parser.parse_args()
    ready, message = check(args.lake.resolve(), args.scratch.resolve())
    print(message)
    sys.exit(0 if ready else 2)
