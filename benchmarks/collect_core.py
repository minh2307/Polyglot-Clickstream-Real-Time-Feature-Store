"""Collect the matched core benchmark from isolated, disposable Docker projects."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import http.client
from itertools import chain
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import URLError
from urllib.parse import quote, urlparse
from urllib.request import Request, urlopen
import uuid

from compare_releases import ROLES, ROUTES, read, require, sha256, utc, validate
from phase9 import development_candidates, score_measurement, search_evidence, service_normalizer
import streaming
from streaming_preflight import check as check_streaming

ROOT = Path(__file__).resolve().parents[1]
IMAGES = {
    "api": "polyglot-clickstream-api:latest",
    "cdc": "polyglot-cdc-consumers:latest",
    "spark": "polyglot-spark-etl:latest",
    "duckdb": "polyglot-duckdb-analytics:latest",
    "mongodb": "mongo:7",
    "redis": "redis:7-alpine",
    "k6": "grafana/k6:latest",
    "maven": "maven:3.9.9-eclipse-temurin-21-alpine",
}
LIMITS = dict(zip((*ROLES, "k6", "spark", "duckdb", "mongo-init"),
                  ((2, 768), (2, 1024), (1, 384), (1, 256), (1, 256), (1, 256),
                   (4, 2048), (2, 1024), (.5, 256)), strict=True))
TRENDS = dict(zip(ROUTES, ("single_ingest_duration_ms", "batch_ingest_duration_ms",
                          "serving_trending_duration_ms", "serving_user_feature_duration_ms",
                          "serving_product_feature_duration_ms"), strict=True))
REFS = {"v1": "v1.0.0", "v2": "release/v2.0"}
TOKENS = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4}
MIB = 1024 ** 2
SEARCH_FIXTURE = Path(__file__).parent / "fixtures/phase9/search.json"
ML_IMAGE = "polyglot-ml-inference:latest"


def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def write(path, value):
    path.write_bytes(encoded(value))
    return path


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def epoch_ms(value):
    return round(datetime.fromisoformat(value).timestamp() * 1000)


def shell(*args, env=None, timeout=180, ok=(0,)):
    result = subprocess.run(args, cwd=ROOT, env=env, text=True, capture_output=True, timeout=timeout)
    if result.returncode not in ok:
        raise RuntimeError(f"{' '.join(map(str, args[:6]))} exited {result.returncode}\n{result.stderr[-2000:]}"
                           f"\n{result.stdout[-2000:]}")
    return result


def resolve_commit(ref):
    local = shell("git", "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}", ok=(0, 1))
    if local.returncode == 0:
        return local.stdout.strip()
    return shell("git", "rev-parse", "--verify", f"refs/remotes/origin/{ref}^{{commit}}").stdout.strip()


def disk(path, reserve_mib=0):
    require(shutil.disk_usage(path).free >= (4608 + reserve_mib) * MIB,
            f"Disk preflight for {path} requires {4608 + reserve_mib} MiB free")


def lake_replay_fixture(anchor):
    """Matched Bronze rows with eligibility labels independent of replay implementation."""
    prior = (datetime.fromisoformat(anchor) - timedelta(days=3)).isoformat().replace("+00:00", "Z")
    return [
        {"eligible": i < 10, "record": {
            "event_id": f"evt_bench_replay_{i:02}", "schema_version": "1.0", "source": "simulator",
            "event_type": "checkout_completed", "user_id": f"replay_user_{i}", "session_id": f"replay_session_{i}",
            "event_timestamp": prior, "ingested_at": anchor,
            "payload": {"order_id": f"replay_order_{i}", "item_count": 1, "currency": "USD",
                        "total_amount": "12,34" if i < 10 else "1,234",
                        "items": [{"product_id": "replay_product", "quantity": 1, "unit_price": "12.34"}]},
        }}
        for i in range(12)
    ]


def bronze_index(lake):
    files = sorted(path for path in (lake / "bronze").glob("ingest_date=*/*.jsonl") if path.stat().st_size)
    return [
        dict(batch_seq=i, prev_batch_seq=i - 1, archive_status="COMMITTED", sha256=sha256(path),
             ingest_date=path.parent.name.removeprefix("ingest_date="), file_path=str(path.relative_to(lake / "bronze")),
             event_count=len(path.read_bytes().splitlines()))
        for i, path in enumerate(files, 1)
    ]


def canonical_bronze(records, anchor):
    fields = ("event_id", "schema_version", "event_type", "source", "user_id", "session_id",
              "event_timestamp", "payload", "context")
    return [dict({key: event[key] for key in fields if key in event}, ingested_at=anchor) for event in records]


def lake_history_batches(events, anchor):
    # Reconstruct the same seed independently of k6 route order (streaming can repeat batch100).
    seed = {event["event_id"]: event for event in events}
    ordered = [seed[key] for key in sorted(seed)]
    batches = []
    for days in (8, 6, 4, 2):
        delta = timedelta(days=days)
        as_of = (datetime.fromisoformat(anchor) - delta).isoformat().replace("+00:00", "Z")
        batch = canonical_bronze(deepcopy(ordered), as_of)
        prefix = f"h{days:02}_"
        for event in batch:
            event["event_id"] = "evt_" + prefix + event["event_id"].removeprefix("evt_")
            for key in ("session_id", "user_id"):
                event[key] = prefix + event[key]
            if "order_id" in event["payload"]:
                event["payload"]["order_id"] = prefix + event["payload"]["order_id"]
            event["event_timestamp"] = (datetime.fromisoformat(event["event_timestamp"]) - delta
                                        ).isoformat().replace("+00:00", "Z")
        batches.append({"as_of": as_of, "events": batch})
    return batches


def fixture(directory, smoke, phase=7, streaming_suite=False):
    corpus, metadata = directory / "events.jsonl", directory / "events.manifest.json"
    manifest = json.loads(metadata.read_bytes())
    require(utc(manifest["base_time"]) and sha256(corpus) == manifest["dataset_sha256"],
            "Fixture SHA-256 or UTC anchor mismatch")
    rows = [json.loads(row) for row in corpus.read_bytes().splitlines()]
    dirty = set(manifest["dirty_indices"])
    late = set(manifest["late_indices"])
    anchor = manifest["base_time"]
    require(len(rows) == manifest["events"]
            and dirty == {i for i, row in enumerate(rows) if row["payload"] == {}}
            and late == {i for i, row in enumerate(rows) if epoch_ms(anchor) - epoch_ms(row["event_timestamp"]) > 300_000}
            and len(dirty) == int(Decimal(str(manifest["dirty_rate"])) * len(rows))
            and len(late) == int(Decimal(str(manifest["late_rate"])) * len(rows)),
            "Fixture counts, dirtiness or lateness mismatch")
    canonical = {}
    duplicate = []
    for i, row in enumerate(rows):
        require(re.fullmatch(r"evt_[a-zA-Z0-9_-]{8,64}", row["event_id"]), "Invalid event ID in fixture")
        if i not in dirty:
            if row["event_id"] in canonical:
                duplicate.append(row["event_id"])
            else:
                canonical[row["event_id"]] = row
    valid = list(canonical.values())
    warm_count = 10 if smoke else 100
    require(len(valid) >= (warm_count + 300 if smoke else warm_count + 1000) and duplicate and dirty and late,
            "Fixture needs enough clean unique events and at least one dirty, late and duplicate event")
    warm = valid[:warm_count]
    measured = valid[warm_count:]
    count100 = (len(measured) // 3) // 100 * 100
    count50 = ((len(measured) - count100) * 3 // 4) // 50 * 50
    batch100 = measured[:count100]
    batch = measured[count100:count100 + count50]
    mixed = measured[count100 + count50:]
    products = sorted({
        product["product_id"] for row in valid for product in [row["payload"], *row["payload"].get("items", [])]
        if "product_id" in product
    })
    users = sorted({row["user_id"] for row in valid})
    plan = {
        "anchor": anchor, "users": users, "products": products, "timeout_ms": 5000,
        "warmup_seconds": 2, "warm": warm,
        "mixed_slot_ms": 80, "mixed_batch_slot_ms": 400, "warm_get_iterations": 64,
        "warm_single_events": min(12, warm_count - 1),
        "k6_script_sha256": sha256(ROOT / "benchmarks/k6/core.js"),
        "duplicate_probe": warm[0]["event_id"],
        "mixed": mixed, "batch": [batch[i:i + 50] for i in range(0, count50, 50)],
        "batch100": [batch100[i:i + 100] for i in range(0, count100, 100)],
        "execution": {"mixed_vus": 8, "batch_vus": 2, "batch_size": 50, "batch_slo_size": 100,
                      "batch_slo_vus": 2, "max_seconds": 75},
        "expect": {"all_planned_writes_accepted_once": True, "duplicate_warmup_status": "DUPLICATE_IGNORED",
                   "dirty_bronze_rows": len(dirty), "exact_parity": True, "corpus_duplicate_rows": len(duplicate)},
        "fixture_manifest_sha256": sha256(metadata),
    }
    if phase >= 8:
        plan["lake_replay"] = lake_replay_fixture(anchor)
        plan["lake_warm_batches"] = 4
        history = lake_history_batches(valid, anchor)
        plan['lake_history_batches'] = [dict(as_of=batch['as_of'], event_count=len(batch['events']),
                                            sha256=digest(batch['events'])) for batch in history]
    workload = {key: manifest[key] for key in ("seed", "events", "dirty_rate", "late_rate", "base_time", "dataset_sha256")}
    sys.path.insert(0, str(ROOT / "tools/simulator/src"))
    from simulator.generator import CATALOG, SEARCH_TERMS

    workload.update(
        plan_sha256=digest(plan), initial_state_sha256=digest(warm),
        search_queries_sha256=digest(SEARCH_TERMS),
        catalog_sha256=digest([{**item, "price": str(item["price"])} for item in CATALOG]),
        mixed_vus=8, batch_vus=2, batch_size=50, warmup_seconds=2, request_timeout_ms=5000,
    )
    if phase >= 8:
        workload['initial_state_sha256'] = digest({'online': warm, 'lake_history': plan['lake_history_batches']})
    if streaming_suite:
        plan["products"] = sorted({item["product_id"] for item in CATALOG} | set(products))
        plan["mixed"].extend(batch100)
        plan["streaming"] = {"tiers": [50, 100], "max_seconds": 75,
                             "warm_cutoff": streaming.cutoffs(plan)[0].isoformat()}
        workload["plan_sha256"] = digest(plan)
    if phase >= 9:
        search = json.loads(SEARCH_FIXTURE.read_bytes())
        plan["search_fixture"] = search
        workload.update(plan_sha256=digest(plan), catalog_sha256=digest(search["catalog"]),
                        search_queries_sha256=digest([search["historical"], search["held_out"]]))
    if phase == 10:
        from chaos import FIXTURE, load_events
        plan["chaos_fixture_sha256"] = load_events(FIXTURE)[1]
        workload["plan_sha256"] = digest(plan)
    return plan, workload, [rows[i] for i in sorted(dirty)]


def source_snapshot(release, directory):
    paths = ("services/ingestion-serving-api", "services/cdc-consumers/src",
             "pipelines/spark-etl/src", "analytics/duckdb/src", "infra/mongo")
    directory.mkdir()
    if release == "v1":
        archive = subprocess.check_output(("git", "archive", REFS[release], *paths), cwd=ROOT)
        subprocess.run(("tar", "-xf", "-", "-C", directory), input=archive, check=True)
    else:
        for path in (*paths, "pipelines/spark-etl/contracts"):
            shutil.copytree(ROOT / path, directory / path,
                            ignore=shutil.ignore_patterns("target", "__pycache__", ".pytest_cache", ".git"))
    return digest({str(file.relative_to(directory)): sha256(file)
                   for file in sorted(directory.rglob("*")) if file.is_file()})


def verify_paired_lake(directories):
    inputs = [sha256(directory / "bronze-inputs.json") for directory in directories]
    require(inputs[0] == inputs[1], "Bronze input bytes differ across the paired Phase 8 runs")
    reports = [json.loads((directory / "cutover.json").read_bytes()) for directory in directories]
    require(reports[0] == reports[1], "Parquet/Iceberg cutover differs in funnel, revenue or OLAP")


def write_warm_batch(partition, rows, batch, batches):
    start, end = len(rows) * batch // batches, len(rows) * (batch + 1) // batches
    name = "warm.jsonl" if batches == 1 else f"warm-{batch:03d}.jsonl"
    (partition / name).write_bytes(b"".join(map(encoded, rows[start:end])))


def incremental_silver_count(incremental, initial, warm, *, iceberg):
    # Iceberg reports the whole table, while frozen V1 reports only rewritten date partitions.
    if iceberg:
        previous = initial["valid_rows_deduped"]
    else:
        written = set(incremental["written_event_dates"])
        previous = sum(datetime.fromisoformat(event["event_timestamp"]).astimezone(timezone.utc).date().isoformat()
                       in written for event in warm)
    return incremental["valid_rows_deduped"] - previous


def memory_bytes(display):
    value, unit = re.fullmatch(r"([0-9.]+)\s*([A-Za-z]+)", display.split("/")[0].strip()).groups()
    return round(Decimal(value) * TOKENS[unit])


def memory_metrics(samples, artifact, roles=ROLES):
    require(samples and all(set(sample["bytes"]) == set(roles) for sample in samples), "Missing Docker stats roles")
    return {"sample_interval_ms": 1000, "sample_count": len(samples),
            "peak_by_role_bytes": {role: max(s["bytes"][role] for s in samples) for role in roles},
            "peak_always_on_bytes": max(sum(s["bytes"][role] for role in ROLES) for s in samples), "raw_samples": artifact}


def wait_for(callback, seconds, label):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        result = callback()
        if result:
            return result
        time.sleep(.25)
    raise RuntimeError(f"Timed out waiting for {label}")


def host_io():
    pressure = Path('/proc/pressure/io').read_text().splitlines()[0]
    total = int(re.search(r'total=(\d+)', pressure)[1])
    blocked = int(re.search(r'(?m)^procs_blocked (\d+)', Path('/proc/stat').read_text())[1])
    return total, blocked


def wait_for_quiet_io(seconds=60, quiet_seconds=3):
    """Require consecutive low-stall seconds; never discard a timed latency sample."""
    previous, _ = host_io()
    quiet, samples = 0, []
    for _ in range(seconds):
        time.sleep(1)
        current, blocked = host_io()
        stalled_us = current - previous
        quiet = quiet + 1 if 0 <= stalled_us <= 5000 and blocked == 0 else 0
        samples.append(dict(at=now(), io_stall_us=stalled_us, blocked=blocked, quiet_seconds=quiet))
        if quiet >= quiet_seconds:
            return samples
        previous = current
    raise RuntimeError('Timed out waiting for host I/O to settle')


def wait_for_quiet_jvm(read_metrics, seconds=60, quiet_seconds=3):
    def counters():
        metrics = read_metrics().decode()
        values = [float(re.search(r'(?m)^' + name + r'(?:\{[^\n]*\})? ([0-9.E+]+)$', metrics)[1])
                  for name in ('jvm_compilation_time_ms_total', 'process_cpu_time_ns_total')]
        return (*values, time.monotonic())

    compilation, cpu, stamp = counters()
    quiet, samples = 0, []
    for _ in range(seconds):
        time.sleep(1)
        next_compilation, next_cpu, next_stamp = counters()
        elapsed = next_stamp - stamp
        compile_ms = next_compilation - compilation
        cpu_cores = (next_cpu - cpu) / 1e9 / elapsed
        quiet = quiet + 1 if 0 <= compile_ms <= 20 and 0 <= cpu_cores <= .25 else 0
        samples.append(dict(at=now(), compilation_ms=compile_ms, cpu_cores=cpu_cores, quiet_seconds=quiet))
        if quiet >= quiet_seconds:
            return samples
        compilation, cpu, stamp = next_compilation, next_cpu, next_stamp
    raise RuntimeError('Timed out waiting for JVM compilation/CPU to settle')


def metrics_from_k6(raw, deliveries, wall, artifact):
    metrics = raw["metrics"]
    count = Counter(item["route"] for item in deliveries)
    latency = {}
    for route, trend in TRENDS.items():
        data = metrics[trend] if count[route] else {"med": 0, "p(95)": 0, "p(99)": 0}
        latency[route] = dict(samples=count[route], p50_ms=data["med"], p95_ms=data["p(95)"], p99_ms=data["p(99)"])
    http = metrics["http_reqs"]["count"]
    require(http == len(deliveries) == sum(count.values()), "k6 request sample counts do not reconcile")
    single = sum(len(item["accepted"]) for item in deliveries if item["route"] == "single_ingest")
    batch = sum(len(item["accepted"]) for item in deliveries if item["route"] == "batch_ingest")
    check = metrics["checks"]
    return dict(wall_seconds=wall, http_requests=http, http_reqs_per_sec=http / wall,
                http_req_failed_rate=metrics["http_req_failed"]["value"],
                checks_pass_rate=check["passes"] / (check["passes"] + check["fails"]),
                single_accepted=single, batch_accepted=batch, batch_events_per_sec=batch / wall,
                combined_events_per_sec=(single + batch) / wall, summary_export=artifact, **latency)


class Collection:
    def __init__(self, source, scratch, evidence, output, release, images, smoke, phase=7, model_dir=None, tier=0):
        self.source, self.scratch, self.evidence, self.output = source, scratch, evidence, output
        self.release, self.images, self.smoke = release, images, smoke
        self.phase = phase
        self.tier = tier
        self.exact = tier and release == "v2"
        self.iceberg = phase >= 8 and release == "v2"
        self.model_dir = model_dir
        self.project = f"phase{phase}-{uuid.uuid4().hex[:12]}"
        self.db = self.project.replace("-", "_")
        self.network = f"{self.project}_default"
        self.lake = evidence / "lake-scratch"
        self.lake.mkdir()
        self.jar = source / "services/ingestion-serving-api/target/benchmark.jar"
        self.env = dict(os.environ, BENCH_SOURCE=str(source), BENCH_LAKE=str(self.lake), BENCH_DB=self.db,
                        BENCH_JAR=str(self.jar), BENCH_JAVA_OPTS="-Xms256m -Xmx512m -XX:+UseG1GC" if release == "v1"
                        else "-Xms160m -Xmx384m -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:CICompilerCount=2 -XX:ActiveProcessorCount=2",
                        BENCH_LAKE_OWNER=f"{os.getuid()}:{os.getgid()}",
                        BENCH_API_IMAGE=images["api"], BENCH_CDC_IMAGE=images["cdc"],
                        BENCH_MONGO_IMAGE=images["mongodb"], BENCH_REDIS_IMAGE=images["redis"])
        self.compose = ("docker", "compose", "--env-file", "/dev/null", "-p", self.project,
                        "-f", str(ROOT / "benchmarks/compose.core.yml"))
        if self.exact:
            self.compose += ("-f", str(ROOT / "benchmarks/streaming.compose.yml"), "--profile", "streaming-v2")
        self.samples, self.sample_errors = [], []
        self.stop_sampling = threading.Event()
        self.one_shot = set()

    def artifact(self, path):
        return {"path": os.path.relpath(path, self.output.parent), "sha256": sha256(path)}

    def call(self, *args, **kwargs):
        return shell(*self.compose, *args, env=self.env, **kwargs).stdout.strip()

    def mongo(self, javascript):
        return json.loads(self.call("exec", "-T", "mongodb", "mongosh", "--quiet", self.db,
                                    "--eval", f"print(JSON.stringify({javascript}))"))

    def redis(self, *args):
        return self.call("exec", "-T", "redis", "redis-cli", "--raw", *args)

    def http(self, path, body=None, status=200):
        data = encoded(body) if body is not None else None
        req = Request(f"{self.api}{path}", data=data, headers={"Content-Type": "application/json"})
        with urlopen(req, timeout=5) as resp:
            require(resp.status == status, f"Unexpected HTTP {resp.status} for {path}")
            return resp.read()

    def steady_state(self, expected, profile):
        samples = []

        def drained():
            cold = self.bronze_records().keys()
            hot = self.hot_times(expected).keys()
            backlog = dict(cold=len(expected - cold), hot=len(expected - hot))
            samples.append(dict(at=now(), backlog=backlog))
            return not any(backlog.values())

        wait_for(drained, 55, 'zero Hot/Cold CDC backlog before ' + profile)
        io = wait_for_quiet_io()
        jvm = wait_for_quiet_jvm(lambda: self.http('/actuator/prometheus'))
        write(self.evidence / f'steady-state-{profile}.json',
              dict(ready_at=now(), backlog=samples[-1]['backlog'], drain_samples=samples, io_samples=io, jvm_samples=jvm))

    def warmup_http_burst(self, plan, *, workers=8, rounds_per_worker=64, batch_workers=2, batch_rounds=8):
        """Pre-warm JVM C2 JIT, Tomcat virtual threads, and Mongo/Redis pools via persistent keep-alive."""
        warmup_started = now()
        parsed = urlparse(self.api)
        host, port = parsed.hostname, parsed.port or 80
        anchor = plan["anchor"]
        users = plan["users"]
        products = plan["products"]
        warm_events = plan["warm"]
        warm_payloads = [encoded(event) for event in warm_events]
        batch_payload = encoded({"events": warm_events[:min(50, len(warm_events))]})
        trending_path = "/api/v1/trending/products?limit=10" + ("&precision=exact" if self.exact else "")
        headers = {"Content-Type": "application/json", "Connection": "keep-alive"}

        def run_mixed(worker_id):
            conn = http.client.HTTPConnection(host, port, timeout=5)
            try:
                for step in range(rounds_per_worker):
                    idx = worker_id * rounds_per_worker + step
                    conn.request("POST", "/api/v1/events", body=warm_payloads[idx % len(warm_payloads)], headers=headers)
                    resp = conn.getresponse()
                    resp.read()
                    require(resp.status == 200, f"Unexpected HTTP {resp.status} during single-ingest warmup")
                    for path in (
                        trending_path,
                        f"/api/v1/features/users/{quote(users[idx % len(users)], safe='')}?as_of={anchor}",
                        f"/api/v1/features/products/{quote(products[idx % len(products)], safe='')}?as_of={anchor}",
                    ):
                        conn.request("GET", path, headers={"Connection": "keep-alive"})
                        get_resp = conn.getresponse()
                        get_resp.read()
                        require(get_resp.status == 200, f"Unexpected HTTP {get_resp.status} during GET warmup {path}")
            finally:
                conn.close()

        def run_batch(_worker_id):
            conn = http.client.HTTPConnection(host, port, timeout=5)
            try:
                for _ in range(batch_rounds):
                    conn.request("POST", "/api/v1/events/batch", body=batch_payload, headers=headers)
                    resp = conn.getresponse()
                    body = json.loads(resp.read())
                    require(resp.status == 202 and body.get("accepted_count") == 0,
                            f"Unexpected batch warmup response {resp.status}")
            finally:
                conn.close()

        with ThreadPoolExecutor(max_workers=workers + batch_workers) as pool:
            futures = [pool.submit(run_mixed, w) for w in range(workers)]
            futures.extend(pool.submit(run_batch, b) for b in range(batch_workers))
            for future in futures:
                future.result()
        return dict(
            started_at=warmup_started, finished_at=now(), workers=workers,
            requests_per_online_route=workers * rounds_per_worker,
            batch_requests=batch_workers * batch_rounds,
            persistent_connections=True, measured=False)

    def sample(self, containers):
        deadline = time.monotonic()
        while not self.stop_sampling.is_set():
            try:
                disk("/")
                stamp = now()
                raw = shell("docker", "stats", "--no-stream", "--format", "{{json .}}",
                            *containers.values(), timeout=10).stdout
                rows = [json.loads(line) for line in raw.splitlines()]
                by_id = {row["ID"][:12]: row for row in rows}
                samples = {role: memory_bytes(by_id[cid[:12]]["MemUsage"]) for role, cid in containers.items()}
                self.samples.append({"sampled_at": stamp, "bytes": samples, "docker_stats": rows})
            except Exception as err:
                self.sample_errors.append(str(err))
                self.stop_sampling.set()
            deadline += 1
            self.stop_sampling.wait(max(0, deadline - time.monotonic()))

    def k6(self, plan, profile):
        directory = self.evidence / profile
        directory.mkdir()
        name = f"{self.project}-k6-{profile}"
        self.one_shot.add(name)
        args = ("docker", "run", "--rm", "--name", name, "--pull=never", "--network", self.network,
                "--memory", "256m", "--cpus", "1",
                "--user", f"{os.getuid()}:{os.getgid()}",
                "-v", f"{self.scratch / 'plan.json'}:/fixture/plan.json:ro",
                "-v", f"{self.scratch / 'core.js'}:/scripts/core.js:ro",
                "-v", f"{directory}:/out", "-e", f"PROFILE={profile}",
                "-e", f"EXACT_TRENDING={int(bool(self.exact))}", self.images["k6"],
                "run", "--quiet", "--log-format", "raw", "--console-output", "/out/requests.jsonl",
                "--summary-trend-stats", "med,p(95),p(99),max", "--summary-export", "/out/summary.json", "/scripts/core.js")
        start = time.monotonic()
        result = shell(*args, timeout=105, ok=tuple(range(256)))
        wall = time.monotonic() - start
        summary = directory / "summary.json"
        (directory / "k6.log").write_text(result.stdout + result.stderr)
        write(directory / "process.json", {"exit_code": result.returncode, "monotonic_elapsed_seconds": wall})
        require(result.returncode == 0, f"k6 {profile} failed; see {directory / 'k6.log'}")
        raw = json.loads(summary.read_bytes())
        deliveries = []
        for line in (directory / "requests.jsonl").read_text().splitlines():
            deliveries.append(json.loads(line[line.index("{"):]))
        expected = {("batch_ingest", index) for index in range(len(plan["batch100" if profile == "slo" else "batch"]))}
        if profile != "slo":
            expected.update((route, index) for route in ROUTES if route != "batch_ingest"
                            for index in range(len(plan["mixed"])))
        require(len(deliveries) == len(expected) and {(r["route"], r["index"]) for r in deliveries} == expected,
                f"k6 {profile} did not execute the fixed schedule")
        require(not any(item["status"] >= 500 for item in deliveries), f"k6 {profile} returned server errors")
        ids = [event for item in deliveries for event in item["accepted"]]
        require(len(ids) == len(set(ids)), f"k6 {profile} acknowledged a duplicate insert")
        if self.tier:
            planned_ids = {event["event_id"] for event in plan["mixed"]}
            planned_ids.update(event["event_id"] for batch in plan["batch"] for event in batch)
            require(set(ids) == planned_ids, f"k6 {profile} did not accept the full matched corpus")
        # k6 window excludes Docker startup. Its unrounded duration comes from count / exported rate.
        rate = raw["metrics"]["http_reqs"]["rate"]
        wall = raw["metrics"]["http_reqs"]["count"] / rate
        return metrics_from_k6(raw, deliveries, wall, self.artifact(summary)), set(ids)

    def bronze_records(self):
        return {event["event_id"]: event for path in self.lake.glob("bronze/ingest_date=*/*.jsonl")
                for line in path.read_bytes().splitlines() if (event := json.loads(line))}

    def hot_times(self, ingested):
        # Older release markers carry only the fixed 72-hour TTL.
        ids = sorted(ingested)
        script = """local out={}
        for _, id in ipairs(ARGV) do
            local key = 'bench:processed:hot:' .. id
            local marker = redis.call('GET', key)
            local committed = marker and string.match(marker, ':(%d+)$')
            local expires = redis.call('PEXPIRETIME', key)
            out[#out + 1] = tonumber(committed) or (expires > 0 and expires - 259200000 or -1)
        end
        return out"""
        return {event: int(commit) for i in range(0, len(ids), 200)
                for event, commit in zip(ids[i:i + 200], self.redis("EVAL", script, "0", *ids[i:i + 200]).splitlines(),
                                         strict=True) if int(commit) >= 0}

    def etl(self, kind, *args):
        spark = kind == "spark"
        package = "pipelines/spark-etl" if spark else "analytics/duckdb"
        image = self.images[kind]
        cpu, ram = LIMITS[kind]
        lake = str(self.lake) + ":/data/lake" + ("" if spark else ":ro")
        options = ("-e", f"SPARK_DRIVER_MEMORY={'768m' if self.release == 'v2' else '1280m'}",
                   "-e", "SPARK_MASTER=local[4]",
                   "-e", f"SPARK_SHUFFLE_PARTITIONS={'2' if self.release == 'v2' else '8'}") if spark else ("-e", "DUCKDB_MEMORY_LIMIT=768MB",
                                                                     "-e", "DUCKDB_THREADS=4")
        if self.iceberg:
            args = ("--storage", "iceberg", *args)
            if spark and not ({"compact", "dlq-replay"} & set(args)):
                args = (*args, "--archive-index", "/data/lake/bronze-index.json")
        if not spark and "pit-dataset" in args:
            options += ("-v", f"{self.evidence}:/evidence")
        if spark:
            options += ("--tmpfs", "/tmp:rw,exec,size=384m")
        if spark and self.release == "v2":
            options += ("-v", f"{self.source / package / 'contracts'}:/app/contracts:ro")
        disk("/")
        start = time.monotonic_ns()
        name = f"{self.project}-{kind}"
        self.one_shot.add(name)
        result = shell("docker", "run", "--rm", "--name", name, "--pull=never", "--network", self.network,
                       "--memory", f"{ram}m", "--cpus", str(cpu), "--user", f"{os.getuid()}:{os.getgid()}",
                       "-v", f"{self.source / package / 'src'}:/app/src:ro",
                       "-v", lake, *options, image, *args, timeout=300, ok=(0, 2) if not spark else (0,))
        elapsed = (time.monotonic_ns() - start) / 1_000_000
        with (self.evidence / f"{kind}.log").open("a") as stream:
            stream.write(result.stderr)
        return json.loads(result.stdout), elapsed

    def pit_probe(self, plan, parity):
        snapshot = json.loads((self.lake / "iceberg/generation.json").read_bytes())["tables"]["events"]["snapshot_id"]
        anchors = [{"anchor_event_id": f"pit_probe_{i}", "user_id": user, "product_id": product, "as_of": plan["anchor"]}
                   for i, (user, product) in enumerate((u, p) for u in plan["users"] for p in plan["products"])]
        (self.lake / "pit-anchors.jsonl").write_bytes(b"".join(map(encoded, anchors)))
        info, _ = self.etl("duckdb", "--mode", "pit-dataset", "--snapshot-id", str(snapshot),
                           "--anchors", "/data/lake/pit-anchors.jsonl", "--output", "/evidence/pit-probe.jsonl")
        rows = [json.loads(line) for line in (self.evidence / "pit-probe.jsonl").read_bytes().splitlines()]
        users = {item["user_id"]: item["online"] for item in parity["user_checks"]}
        products = {item["product_id"]: item["online"] for item in parity["product_checks"]}
        mismatch = sum(any(abs(row[key] - value) > 0.0001 for key, value in
                           (users[row["user_id"]] | products[row["product_id"]]).items()) for row in rows)
        require(info["rows"] == len(rows) == len(anchors) and mismatch == 0, "PIT/Redis parity differs")
        return {"pit_exact_discrepancies": mismatch, "pit_probes": len(rows), "pit_snapshot_id": snapshot,
                "pit_manifest": info}

    def phase9_run(self, plan, pit):
        fixture = plan["search_fixture"]
        if not self.iceberg:
            return None, search_evidence(fixture)
        disk("/")
        self.call("start", "--wait", "mongodb", "redis")
        self.call("start", "ingestion-serving-api")
        hport = self.call("port", "ingestion-serving-api", "8080").split(":")[-1]
        self.api = f"http://127.0.0.1:{hport}"
        def api_ready():
            try:
                return json.loads(self.http("/actuator/health"))["status"] == "UP"
            except (OSError, ValueError):
                return False

        wait_for(api_ready, 55, "API before ML")
        name = f"{self.project}-ml"
        self.one_shot.add(name)
        shell("docker", "run", "--detach", "--name", name, "--pull=never", "--network", self.network,
              "--memory", "256m", "--cpus", "1", "-p", "127.0.0.1::8000",
              "--user", f"{os.getuid()}:{os.getgid()}",
              "-v", f"{self.model_dir}:/models:ro", "-v", f"{self.evidence}:/evidence:ro", self.images["ml"])
        port = shell("docker", "port", name, "8000/tcp").stdout.strip().split(":")[-1]
        base = f"http://127.0.0.1:{port}"

        def ready():
            try:
                with urlopen(f"{base}/health", timeout=1) as response:
                    return json.load(response)["status"] == "ok"
            except (OSError, ValueError):
                return False

        wait_for(ready, 25, "ML inference")
        write(self.evidence / "search-candidates.json", development_candidates(fixture))
        write(self.evidence / "search-approval.json", fixture["approved"])
        shell("docker", "exec", name, "python", "-m", "ml_inference.search", "publish",
              "--candidates", "/evidence/search-candidates.json", "--approved", "/evidence/search-approval.json")
        search = search_evidence(fixture, service_normalizer(base))
        result = score_measurement(base, plan["users"], plan["products"])
        model = json.loads((self.model_dir / "manifest.json").read_bytes())
        contract = self.artifact(write(self.evidence / "ml-score.json", {**result, **pit, "model": model}))
        return {"score_latency": result["score_latency"], "score_error_rate": result["score_error_rate"],
                "score_contract": contract}, search

    def run(self, index, plan, dirty, provenance):
        started = now()
        self.call("up", "-d", "--pull", "never", "--wait", "mongodb", "redis")
        if self.exact:
            self.call("up", "-d", "--pull", "never", "--wait", "streaming-redis", "redpanda")
            self.call("up", "-d", "--pull", "never", "streaming-bridge", "streaming-worker")
        self.call("up", "-d", "--pull", "never", "ingestion-serving-api", "cdc-hot-consumer", "cdc-cold-consumer")
        port = self.call("port", "ingestion-serving-api", "8080").split(":")[-1]
        self.api = f"http://127.0.0.1:{port}"

        def ready():
            try:
                return json.loads(self.http("/actuator/health"))["status"] == "UP"
            except (OSError, URLError, ValueError):
                return False

        wait_for(ready, 55, "API")
        wait_for(lambda: self.redis("PING") == "PONG" and all(
            "Change Stream" in self.call("logs", "--no-color", role)
            for role in ROLES[-2:]), 45, "both CDC change streams")

        # The first deterministic warm event doubles as the end-to-end readiness probe.
        probe, *warm = plan["warm"]
        self.http("/api/v1/events", probe, 202)
        wait_for(lambda: self.redis("EXISTS", "bench:processed:hot:" + probe["event_id"]) == "1"
                 and probe["event_id"] in self.bronze_records(), 25, "hot and cold probe")
        require(json.loads(self.http("/api/v1/events", probe))["status"] == "DUPLICATE_IGNORED",
                "Readiness event was not deduplicated")
        for _ in range(plan["warm_single_events"]):
            self.http("/api/v1/events", warm.pop(0), 202)
        for i in range(0, len(warm), 50):
            chunk = warm[i:i + 50]
            body = json.loads(self.http("/api/v1/events/batch", {"events": chunk}, 202))
            require(body["accepted_count"] == len(chunk), "Warmup batch failed")
        warm_ids = {item["event_id"] for item in plan["warm"]}
        wait_for(lambda: warm_ids <= self.bronze_records().keys() and warm_ids <= self.hot_times(warm_ids).keys(),
                 35, "warm up CDC")
        anchor = plan["anchor"]
        if self.exact:
            wait_for(lambda: streaming.caught_up(self, warm_ids), 45, "Phase 11 durable warmup events")
            streaming.finalize(self, streaming.cutoffs(plan)[0], wait_for)
        for _ in range(plan["warm_get_iterations"]):
            self.http("/api/v1/trending/products" + ("?precision=exact" if self.exact else ""))
            self.http(f"/api/v1/features/users/{plan['users'][0]}?as_of={anchor}")
            self.http(f"/api/v1/features/products/{plan['products'][0]}?as_of={anchor}")
        self.steady_state(warm_ids, "before-warmup")
        warmup_report = self.warmup_http_burst(plan)
        write(self.evidence / 'http-warmup.json', warmup_report)
        wait_for(lambda: len(self.bronze_records()) == len(warm_ids)
                 and warm_ids <= self.hot_times(warm_ids).keys(), 15, "pre-measurement CDC settle")
        time.sleep(plan["warmup_seconds"])
        self.steady_state(warm_ids, "mixed")
        (self.evidence / "prometheus-before.txt").write_bytes(self.http("/actuator/prometheus"))
        roles = (*ROLES, *streaming.ROLE_LIMITS) if self.exact else ROLES
        containers = {role: self.call("ps", "-q", role) for role in roles}
        monitor = threading.Thread(target=self.sample, args=(containers,), daemon=True)
        monitor.start()
        try:
            mixed, mixed_ids = self.k6(plan, f"streaming-{self.tier}" if self.tier else "mixed")
            if not self.tier:
                self.steady_state(warm_ids | mixed_ids, "slo")
            batch, batch_ids = self.k6(plan, "slo") if not self.tier else (None, set())
        finally:
            self.stop_sampling.set()
            monitor.join(15)
        require(not self.sample_errors and len(self.samples) > 0, f"Docker stats failed: {self.sample_errors}")
        memory = memory_metrics(self.samples, self.artifact(write(self.evidence / "stats.json", self.samples)), roles)
        (self.evidence / "prometheus-after.txt").write_bytes(self.http("/actuator/prometheus"))
        accepted = mixed_ids | batch_ids
        require(not mixed_ids & batch_ids and not accepted & warm_ids, "Overlap in measured and warmup acceptance")
        mongo = {row["event_id"]: epoch_ms(row["ingested_at"]) for row in self.mongo(
            "db.events.find({},{_id:0,event_id:1,ingested_at:1}).toArray()")}
        write(self.evidence / "mongo-events.json", mongo)
        require(set(mongo) == accepted | warm_ids, "k6 ACCEPTED IDs do not reconcile with MongoDB")
        try:
            wait_for(lambda: accepted <= self.bronze_records().keys() and accepted <= self.hot_times(accepted).keys(),
                     55, "measured events in both CDC sinks")
        except RuntimeError:
            pass
        bronze = self.bronze_records()
        projected = self.hot_times(accepted)
        lags = sorted(max(0, timestamp - mongo[event]) for event, timestamp in projected.items())
        dlq = sorted(set(self.mongo("db.dead_letter_events.distinct('event_id')")) & accepted)
        cdc = dict(hot_p95_lag_ms=lags[math.ceil(.95 * len(lags)) - 1] if lags else 0,
                   hot_samples=len(lags), accepted_events=len(accepted), cold_missing_event_ids=len(accepted - bronze.keys()),
                   dlq_event_ids=len(dlq), dlq_rate=len(dlq) / len(accepted) if accepted else 0)
        write(self.evidence / "cdc.json", {**cdc, "hot_lags_ms": lags, "missing_hot": sorted(accepted - projected.keys()),
              "missing_cold": sorted(accepted - bronze.keys()), "dlq_ids": dlq, "runtime": provenance,
              "project": self.project, "database": self.db, "accepted_measured": sorted(accepted)})
        cdc["report"] = self.artifact(self.evidence / "cdc.json")

        streaming_input = None
        if self.tier:
            streaming_input = write(self.evidence / "streaming-online.json", streaming.capture(self, plan, accepted, wait_for))
            if self.exact:
                self.call("stop", *streaming.ROLE_LIMITS)

        # Keep the original archival records. Run initial Silver/Gold on warm data, then replay
        # the measured and dirty increment using a second partition that excludes warm-up rows.
        self.call("stop", *ROLES)
        archive = self.lake / "bronze"
        archive.rename((self.evidence if self.phase >= 8 else self.lake) / "bronze-cdc-raw")
        warm_day = ((datetime.fromisoformat(anchor) - timedelta(days=1)).date().isoformat()
                    if self.phase >= 8 else anchor[:10])
        warm_part = archive / f"ingest_date={warm_day}"
        warm_part.mkdir(parents=True)
        warm_batch = [bronze[id] for id in sorted(warm_ids)]
        clean = [bronze[id] for id in sorted(accepted & bronze.keys())]
        if self.phase >= 8:
            # Keep live CDC timestamps in raw evidence and use a shared anchor for paired lake inputs.
            warm_batch = canonical_bronze(warm_batch, anchor)
            clean = canonical_bronze(clean, anchor)
        warm_batches = plan.get("lake_warm_batches", 1)
        history_seed = [*plan['warm'], *plan['mixed'],
                        *(event for batch in plan['batch100'] for event in batch),
                        *(event for batch in plan['batch'] for event in batch)]
        history_batches = (lake_history_batches(history_seed, anchor)
                           if plan.get('lake_history_batches') else [])
        for declared, history in zip(plan.get('lake_history_batches', []), history_batches, strict=True):
            require(declared == dict(as_of=history['as_of'], event_count=len(history['events']),
                                     sha256=digest(history['events'])), 'Historical lake fixture differs from its plan')
            day = history['as_of'][:10]
            partition = archive / f'ingest_date={day}'
            partition.mkdir()
            write_warm_batch(partition, history['events'], 0, 1)
            if self.iceberg:
                write(self.lake / 'bronze-index.json', bronze_index(self.lake))
            self.etl('spark', '--step', 'all', '--as-of', history['as_of'], '--ingest-date', day)
        for warm_index in range(warm_batches):
            write_warm_batch(warm_part, warm_batch, warm_index, warm_batches)
            if self.iceberg:
                write(self.lake / "bronze-index.json", bronze_index(self.lake))
            initial, _ = self.etl("spark", "--step", "all", "--as-of", anchor)
        self.artifact(write(self.evidence / "spark-initial.json", initial))
        # Iceberg checkpoints an immutable archive. Preserve warm Bronze on both Phase 8 sides
        # and select the increment below with a distinct, matched ingest partition.
        if self.phase >= 8:
            warm_part = archive / f"ingest_date={anchor[:10]}"
            warm_part.mkdir()
        else:
            (warm_part / "warm.jsonl").unlink()
        (warm_part / "measured.jsonl").write_bytes(b"".join(encoded(event) for event in clean))
        (warm_part / "dirty.jsonl").write_bytes(b"".join(encoded(dict(event, ingested_at=anchor)) for event in dirty))
        labeled = plan.get("lake_replay", [])
        if labeled:
            (warm_part / "replay.jsonl").write_bytes(b"".join(encoded(item["record"]) for item in labeled))
            write(self.evidence / "bronze-inputs.json", bronze_index(self.lake))
        if self.iceberg:
            write(self.lake / "bronze-index.json", bronze_index(self.lake))
        summary, runtime = self.etl("spark", "--step", "all", "--as-of", anchor, "--ingest-date", anchor[:10])
        write(self.evidence / "spark-incremental.json", summary)
        if self.iceberg:
            shutil.copyfile(self.lake / "iceberg/dq-report.json", self.evidence / "dq-report.json")
            compaction, _ = self.etl("spark", "compact")
            require(compaction["rewritten_data_files"] >= 4,
                    "Phase 8 fixture did not create an eligible fragmented partition")
            summary["compaction"] = compaction
        files = [p for p in self.lake.rglob("*") if p.is_file()]
        active = [p.stat().st_size for layer in ("silver", "gold") for p in (self.lake / layer).rglob("*.parquet")]
        b2s, s2g = summary["bronze_to_silver"], summary["silver_to_gold"]
        spark = {key: b2s[key] for key in ("input_files", "raw_rows", "quarantined_rows")}
        warm_rows = chain(warm_batch, *(batch["events"] for batch in history_batches))
        spark["valid_rows_deduped"] = incremental_silver_count(
            b2s, initial["bronze_to_silver"], warm_rows, iceberg=self.iceberg)
        require(spark["valid_rows_deduped"] == len(clean) and b2s["quarantined_rows"] == len(dirty) + len(labeled),
                f"Spark counts do not reconcile: valid {spark['valid_rows_deduped']}/{len(clean)}, "
                f"quarantined {b2s['quarantined_rows']}/{len(dirty) + len(labeled)}")
        spark.update({key: s2g[key] for key in ("funnel_rows", "user_feature_rows", "product_feature_rows")})
        spark.update(step="all", incremental_runtime_ms=runtime,
                     duplicate_rows=b2s["raw_rows"] - b2s["quarantined_rows"] - spark["valid_rows_deduped"],
                     lake_file_count=len(files), lake_total_bytes=sum(p.stat().st_size for p in files),
                     active_data_file_count=len(active), active_data_bytes=sum(active),
                     small_active_data_file_count=sum(size < 16 * MIB for size in active),
                     eligible_replay_rows=sum(item["eligible"] for item in labeled), recovered_rows=0,
                     recovery_rate=0.0 if labeled else None)
        if self.iceberg:
            for key in ("active_data_file_count", "active_data_bytes", "small_active_data_file_count"):
                spark[key] = compaction["iceberg"][key]

        self.call("start", "--wait", "mongodb", "redis")
        self.call("start", "ingestion-serving-api")
        port = self.call("port", "ingestion-serving-api", "8080").split(":")[-1]
        self.api = f"http://127.0.0.1:{port}"
        wait_for(ready, 55, "API after Spark")
        full, _ = self.etl("duckdb", "--mode", "all", "--as-of", anchor, "--users", *plan["users"],
                           "--products", *plan["products"], "--limit", str(min(50, max(10, len(plan["products"])))))
        stream_report = None
        if streaming_input:
            raw_report = shell("docker", "run", "--rm", "--pull=never", "--network=none", "--memory", "768m",
                               "--cpus", "2", "--entrypoint", "python", "-v", f"{self.evidence}:/evidence:ro",
                               "-v", f"{self.lake}:/data/lake:ro",
                               "-v", f"{ROOT / 'analytics/duckdb/src'}:/app/src:ro", self.images["duckdb"],
                               "-m", "analytics.streaming_trending", "/evidence/streaming-online.json",
                               "--lake", "/data/lake", *(("--iceberg",) if self.iceberg else ())).stdout
            stream_report = json.loads(raw_report)
            full["feature_parity"]["streaming"] = stream_report
            full["feature_parity"]["streaming_input"] = self.artifact(streaming_input)
        pit = self.pit_probe(plan, full["feature_parity"]) if self.iceberg and self.phase >= 9 else None
        if self.iceberg:
            self.call("stop", "ingestion-serving-api", "mongodb", "redis")
            replay, _ = self.etl("spark", "dlq-replay", "--contract-version", "1.0",
                                 "--limit", str(len(dirty) + len(labeled)), "--as-of", anchor, "--execute")
            write(self.evidence / "lake-replay.json", replay)
            expected = {item["record"]["event_id"] for item in labeled if item["eligible"]}
            recovered = {item["event_id"] for item in replay["items"] if item["outcome"] == "RECOVERED"}
            require(replay["eligible_replay_rows"] == len(expected) and recovered <= expected
                    and len(recovered) == replay["recovered_rows"], "Unexpected or duplicate Phase 8 replay IDs")
            after, _ = self.etl("duckdb", "--mode", "summary", "--as-of", anchor)
            replay_day = labeled[0]["record"]["event_timestamp"][:10]
            replay_funnel = [day for day in after["olap_summary"]["conversion_funnel_daily"] if day["event_date"] == replay_day]
            require(len(replay_funnel) == 1 and replay_funnel[0]["total_cycles"] == len(recovered)
                    and Decimal(replay_funnel[0]["total_order_revenue"]) == Decimal("12.34") * len(recovered),
                    "Replay revenue or cycle count does not reconcile")
            summary["replay"] = replay
            summary["replay_funnel"] = replay_funnel
            spark["recovered_rows"] = len(recovered)
            spark["recovery_rate"] = len(recovered) / len(expected)
        spark["summary"] = self.artifact(write(self.evidence / "spark.json", summary))
        if self.phase >= 8:
            write(self.evidence / "cutover.json", full["olap_summary"])
        ml = None
        search = full["olap_summary"]["search_no_result_rate"]
        if self.phase >= 9:
            ml, paired_search = self.phase9_run(plan, pit)
            write(self.evidence / "search-paired.json", paired_search)
            counted = shell("docker", "run", "--rm", "--pull=never", "--network=none", "--memory", "256m",
                            "--cpus", "1", "--entrypoint", "python", "-v", f"{self.evidence}:/evidence:ro",
                            "-v", f"{ROOT / 'analytics/duckdb/src'}:/app/src:ro", self.images["duckdb"],
                            "-m", "analytics.search_evidence", "/evidence/search-paired.json").stdout
            search = json.loads(counted)["historical"]
            full["olap_summary"]["paired_search"] = paired_search
        parity = full["feature_parity"]
        by_product = {item["product_id"]: item for item in parity["trending_comparison"]["items"]}
        deltas = []
        for pid in sorted(by_product.keys() | set(plan["products"])):
            item = by_product.get(pid, {})
            online, offline = item.get("online_5m_bucket_score", 0), item.get("offline_exact_1h_score", 0)
            deltas.append(dict(product_id=pid, online_score=online, offline_score=offline,
                               delta_online_minus_offline=online - offline))
        errors = [abs(item["delta_online_minus_offline"]) for item in deltas]
        total, zero = search["total_searches"], search["zero_result_searches"]
        duck = dict(as_of=parity["as_of"], total_searches=total, zero_result_searches=zero,
                    no_result_rate=zero / total if total else None, exact_parity_passed=parity["exact_parity_passed"],
                    exact_discrepancy_count=parity["exact_discrepancy_count"], user_check_count=len(parity["user_checks"]),
                    product_check_count=len(parity["product_checks"]), trending_deltas=deltas,
                    trending_mae=sum(errors) / len(errors) if errors else None,
                    trending_max_abs_delta=max(errors) if errors else None, late_beyond_watermark=None,
                    trending_full_silver_mae=None,
                    summary=self.artifact(write(self.evidence / "duckdb-summary.json", full["olap_summary"])),
                    parity=self.artifact(write(self.evidence / "duckdb-parity.json", parity)))
        if stream_report:
            for field in ("trending_deltas", "trending_mae", "trending_max_abs_delta",
                          "trending_full_silver_mae", "late_beyond_watermark"):
                duck[field] = stream_report[field]
        return dict(index=index, started_at=started, k6=mixed, k6_batch_slo=batch, spark=spark,
                    duckdb=duck, memory=memory, cdc=cdc, ml=ml, chaos=None)

    def close(self):
        try:
            if self.one_shot:
                shell("docker", "container", "rm", "-f", *sorted(self.one_shot), ok=(0, 1))
            logs = self.call("logs", "--no-color")
            (self.evidence / "compose.log").write_text(logs)
        finally:
            self.call("down", "--volumes", "--remove-orphans", timeout=75)
            shutil.rmtree(self.lake, ignore_errors=True)


def mock_record(kind):
    """Minimal deterministic scaffolding for schema smoke, only used by --smoke."""
    from compare_releases import SCHEMAS

    if kind.endswith("?"):
        return None
    if kind.endswith("[]"):
        return []
    if kind.startswith("map/"):
        return {"smoke": mock_record(kind[4:])}
    if kind in SCHEMAS:
        fields = (field.split(":") for field in SCHEMAS[kind].split())
        return {field: mock_record(typ) for field, typ in fields}
    return {"uint": 0, "num": 0, "frac": 0, "numSigned": 0, "str": "smoke", "sha": "0" * 64,
            "gitsha": "0" * 40, "utc": "2000-01-01T00:00:00Z", "bool": False}[kind]


def publish(path, baseline):
    validate(baseline, "Baseline", "root", path.parent, True)
    fd, temp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded(baseline))
        os.replace(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


def interrupted(signum, _frame):
    raise KeyboardInterrupt(f"Signal {signum}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", choices=["v1", "v2", "paired"], required=True)
    parser.add_argument("--suite", choices=["core", "streaming"], required=True)
    parser.add_argument("--fixture", type=Path, required=True, help="Directory with events.jsonl and events.manifest.json")
    parser.add_argument("--out", type=Path, required=True, help="JSON file, or directory for --release paired")
    parser.add_argument("--phase", type=int, choices=(7, 8, 9, 10, 11), default=7)
    parser.add_argument("--model-dir", type=Path, help="Exported PIT-trained model bundle for Phase 9")
    parser.add_argument("--runs", type=int, default=3, help="Number of runs per release (minimum 3)")
    parser.add_argument("--smoke", action="store_true", help="Write deterministic schema-only evidence without Docker")
    args = parser.parse_args(argv)
    releases = ("v1", "v2") if args.release == "paired" else (args.release,)
    output = args.out.resolve()
    directory = output if len(releases) == 2 else output.parent
    paths = {r: directory / f"{r}.json" if len(releases) == 2 else output for r in releases}
    streaming_suite = args.suite == "streaming"
    streaming_paths = (ROOT / "data/lake", ROOT / "benchmarks/raw", directory, args.fixture.resolve())
    if streaming_suite or args.phase == 11:
        ready, message = check_streaming(*streaming_paths)
        print(message, file=sys.stderr)
        if not ready:
            return 2
        if not streaming_suite or args.smoke:
            print("Phase 11 requires --suite streaming and measured runs.", file=sys.stderr)
            return 2
        if any(not path.is_file() for path in paths.values()):
            print("DEFERRED Phase 11 | collect against existing Phase 10 release baselines in --out", file=sys.stderr)
            return 2
        # Streaming runs reuse Phase 8 Silver publication. Phase 9/10 evidence stays in the core suite.
        args.phase = 8
    try:
        core_baselines = {}
        if streaming_suite:
            for release, path in paths.items():
                read(path, release, True)
                core_baselines[release] = json.loads(path.read_bytes())
        require(args.smoke or args.runs >= 3, "Measured baselines require at least three runs per release")
        plan, workload, dirty = fixture(args.fixture.resolve(), args.smoke, args.phase, streaming_suite)
        if streaming_suite:
            require(len(plan["batch"]) >= 20 and len(plan["mixed"]) >= 80,
                    "Streaming fixture needs at least 20 batch and 80 mixed iterations for the 100-VU tier")
        require(not any(path in {args.fixture.resolve() / "events.jsonl", args.fixture.resolve() / "events.manifest.json"}
                        for path in paths.values()), "Output overlaps the fixture")
        refs = {key: resolve_commit(REFS[key]) for key in releases}
        require(not directory.is_relative_to(ROOT / "data/lake"), "Output must be outside the default lake")
        directory.mkdir(parents=True, exist_ok=True)
        if args.smoke:
            evidence = directory / "smoke-evidence.json"
            write(evidence, {"kind": "schema-only", "plan_sha256": workload["plan_sha256"]})
            artifact = {"sha256": sha256(evidence), "path": evidence.name}
            run = mock_record("Run")
            run["k6_batch_slo"] = mock_record("K6")
            run["duckdb"]["exact_parity_passed"] = True
            for obj, field in ((run["k6"], "summary_export"), (run["k6_batch_slo"], "summary_export"),
                               (run["spark"], "summary"), (run["duckdb"], "summary"), (run["duckdb"], "parity"),
                               (run["memory"], "raw_samples"), (run["cdc"], "report")):
                obj[field] = artifact
            for release in releases:
                suite = dict(name="core", workload=workload, environment=mock_record("Env"), runs=[run])
                publish(paths[release], dict(schema_version=1, release=release, git_ref=REFS[release],
                                             commit_sha=refs[release], release_image_digests={"schema": "smoke"},
                                             suites=[suite]))
            return 0
        require(abs(epoch_ms(now()) - epoch_ms(plan["anchor"])) < 20 * 60 * 1000,
                "Live benchmark fixture anchor must be within the current 20-minute window")
        # A compact matched Phase 8 fixture uses prebuilt images and one isolated stack at a time.
        disk("/", 1650 if args.phase >= 8 and workload["events"] <= 1500 else 1800)
        disk(directory, 600)
        docker_version = shell("docker", "version", "--format", "{{.Server.Version}}", timeout=15).stdout.strip()
        images = {role: shell("docker", "image", "inspect", "--format", "{{.Id}}", image, timeout=15).stdout.strip()
                  for role, image in IMAGES.items()}
        if streaming_suite and "v2" in releases:
            compose = ("docker", "compose", "--env-file", "/dev/null",
                       "-f", str(ROOT / "benchmarks/compose.core.yml"),
                       "-f", str(ROOT / "benchmarks/streaming.compose.yml"), "--profile", "streaming-v2")
            shell(*compose, "pull", "redpanda", "streaming-redis", timeout=300)
            shell(*compose, "build", "streaming-bridge", timeout=300)
            for role, image in (("redpanda", "docker.redpanda.com/redpandadata/redpanda:v25.3.11"),
                                ("streaming-redis", "redis:7.4-alpine"),
                                ("streaming-worker", "polyglot-streaming-v2:local")):
                images[role] = shell("docker", "image", "inspect", "--format", "{{.Id}}", image,
                                     timeout=15).stdout.strip()
            images["streaming-bridge"] = images["streaming-worker"]
        if args.phase >= 9:
            images["ml"] = shell("docker", "image", "inspect", "--format", "{{.Id}}", ML_IMAGE, timeout=15).stdout.strip()
            if "v2" in releases:
                require(args.model_dir is not None, "Phase 9 v2 requires --model-dir")
                args.model_dir = args.model_dir.resolve()
                model = json.loads((args.model_dir / "manifest.json").read_bytes())
                require(sha256(args.model_dir / "model.onnx") == model["sha256"]
                        and 0 <= model["max_probability_delta"] <= 0.0001, "Model digest or ONNX parity is invalid")
        try:
            available = int(re.search(r"(?m)^MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text())[1]) * 1024
            require(available >= 3968 * MIB, "Core needs 3968 MiB available RAM for its largest stage plus 1 GiB reserve")
        except FileNotFoundError:
            pass
        if "v2" in releases:
            require(shell("git", "branch", "--show-current").stdout.strip() == REFS["v2"], "Run v2 on release/v2.0")
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, OverflowError, subprocess.SubprocessError) as err:
        print(f"Benchmark preflight failed: {err}", file=sys.stderr)
        return 2

    signal.signal(signal.SIGTERM, interrupted)
    run_id = uuid.uuid4().hex[:10]
    evidence_root = directory.parent if directory == ROOT / "benchmarks/baselines" else directory
    rawdir = evidence_root / "raw" / run_id
    rawdir.mkdir(parents=True)
    (ROOT / "benchmarks/raw").mkdir(exist_ok=True)
    write(rawdir / "plan.json", plan)
    try:
        cpu = re.search(r"(?m)^model name\s*:\s*(.+)", Path("/proc/cpuinfo").read_text())
        env = dict(host_id=platform.node(), cpu_model=cpu[1] if cpu else platform.machine(),
                   os_kernel=platform.release(), arch=platform.machine(), docker_version=docker_version,
                   aggregate_limits={"cpus": 8, "ram_bytes": 2944 * MIB}, limiter_mode="disabled",
                   per_role_limits={key: {"cpus": cores, "ram_bytes": ram * MIB} for key, (cores, ram) in LIMITS.items()},
                   tool_image_digests={key: images[key] for key in ("k6", "spark", "duckdb", "maven")})
        results = {}
        provenance = {}
        with tempfile.TemporaryDirectory(prefix=".bench_tmp-", dir=ROOT / "benchmarks/raw") as temporary:
            temp = Path(temporary)
            plan_path = write(temp / "plan.json", plan)
            script_path = temp / "core.js"
            shutil.copyfile(ROOT / "benchmarks/k6/core.js", script_path)
            require(sha256(script_path) == plan["k6_script_sha256"], "The k6 script changed after fixture preparation")
            for release in releases:
                source = temp / release
                source_sha = source_snapshot(release, source)
                project = source / "services/ingestion-serving-api"
                print(f"Building {release} from {REFS[release]}", flush=True)
                build = shell("docker", "run", "--rm", "--pull=never", "--memory", "768m", "--cpus", "2", "-v", "maven_repo_cache:/root/.m2", "-v", f"{project}:/app", "-w", "/app",
                              "-e", f"BUILD_OWNER={os.getuid()}:{os.getgid()}",
                              images["maven"], "sh", "-c",
                              "trap '[ ! -e target ] || chown -R \"$BUILD_OWNER\" target' EXIT; "
                              'mvn -B -Dmaven.test.skip=true package', timeout=180)
                (rawdir / f"maven-{release}.log").write_text(build.stdout + build.stderr)
                jar = next((project / "target").glob("*.jar"))
                jar.rename(project / "target/benchmark.jar")
                image_names = ("api", "cdc", "spark", "duckdb", "mongodb", "redis")
                if args.phase >= 9 and release == "v2":
                    image_names += ("ml",)
                provenance[release] = {"source_sha256": source_sha, "jar_sha256": sha256(project / "target/benchmark.jar"),
                                       "harness_js_sha256": sha256(script_path),
                                       "plan_sha256": sha256(plan_path),
                                       "git_dirty": release == "v2" and bool(shell("git", "status", "--porcelain").stdout)}
                if streaming_suite:
                    results[release] = core_baselines[release]
                    results[release]["suites"] = [s for s in results[release]["suites"] if s["name"] == "core"]
                    results[release]["release_image_digests"].update({
                        key: images[key] for key in streaming.ROLE_LIMITS if release == "v2"
                    })
                    provenance[release]["streaming_commit_sha"] = refs[release]
                    if release == "v2":
                        provenance[release]["streaming_image_sha"] = images["streaming-worker"]
                else:
                    results[release] = dict(schema_version=1, release=release, git_ref=REFS[release],
                                            commit_sha=refs[release],
                                            release_image_digests={key: images[key] for key in image_names},
                                            suites=[dict(name="core", workload=workload, environment=env, runs=[])])
                write(rawdir / f"{release}-collection.json", results[release])
            for tier in ((50, 100) if streaming_suite else (0,)):
                suites = {}
                for release in releases:
                    if not tier:
                        suites[release] = results[release]["suites"][0]
                        continue
                    tier_env = {**env, "aggregate_limits": {"cpus": 11, "ram_bytes": 5760 * MIB}}
                    if release == "v2":
                        tier_env["per_role_limits"] = {
                            **env["per_role_limits"],
                            **{key: {"cpus": cores, "ram_bytes": ram * MIB}
                               for key, (cores, ram) in streaming.ROLE_LIMITS.items()},
                        }
                    suites[release] = dict(name=f"streaming-{tier}", environment=tier_env, runs=[],
                                           workload={**workload, "mixed_vus": tier * 4 // 5, "batch_vus": tier // 5})
                    results[release]["suites"].append(suites[release])
                for index in range(1, args.runs + 1):
                    for release in (releases if index % 2 else reversed(releases)):
                        if tier:
                            ready, message = check_streaming(*streaming_paths)
                            if not ready:
                                print(message, file=sys.stderr)
                                return 2
                        print(f"Collecting {suites[release]['name']} run {index}/{args.runs} for {release} ({run_id})", flush=True)
                        disk("/", 900)
                        evidence = rawdir / (f"{release}-{tier}-{index}" if tier else f"{release}-{index}")
                        evidence.mkdir()
                        collectors = Collection(temp / release, temp, evidence, paths[release], release, images,
                                                False, args.phase, args.model_dir, tier)
                        try:
                            run = collectors.run(index, plan, dirty, provenance[release])
                            write(evidence / "run.json", run)
                            validate(run, "Run", f"{release}/{index}", directory, True)
                        finally:
                            collectors.close()
                        if args.phase == 10 and release == "v2":
                            from chaos import FIXTURE, isolated_run
                            report = isolated_run(f"phase10-chaos-{uuid.uuid4().hex[:12]}",
                                                  FIXTURE, evidence / "chaos-evidence",
                                                  collectors.source, collectors.jar, images)
                            require(report["fixture_sha256"] == plan["chaos_fixture_sha256"], "Chaos fixture changed")
                            fields = ("redis_rebuild_mttr_ms", "cold_missing_event_ids", "resume_missing_event_ids",
                                      "post_recovery_parity_discrepancies", "duplicate_side_effects")
                            run["chaos"] = {key: report[key] for key in fields}
                            run["chaos"]["report"] = collectors.artifact(write(evidence / "chaos.json", report))
                        write(evidence / "run.json", run)
                        validate(run, "Run", f"{release}/{index}", directory, True)
                        suites[release]["runs"].append(run)
                        write(rawdir / f"{release}-collection.json", results[release])
                    if args.phase >= 8 and len(releases) == 2:
                        verify_paired_lake([rawdir / (f"{release}-{tier}-{index}" if tier else f"{release}-{index}")
                                            for release in releases])
            for release in releases:
                validate(results[release], "Baseline", "root", directory, True)
            for release in releases:
                publish(paths[release], results[release])
        return 0
    except (Exception, KeyboardInterrupt) as err:
        print(f"Benchmark collection failed: {err}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
