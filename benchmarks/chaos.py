"""Verify recovery on a disposable, inspected Compose project using a frozen fixture."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


PROJECT = re.compile(r"(?:phase10-chaos|chaos)-[a-z0-9][a-z0-9-]{0,27}")
ROLE_NAMES = {"mongodb", "redis", "mongo-init", "ingestion-serving-api",
              "cdc-hot-consumer", "cdc-cold-consumer"}
VOLUMES = {"mongo_data": ("mongodb", "/data/db"), "mongo_config": ("mongodb", "/data/configdb"),
           "redis_data": ("redis", "/data")}
TRACE = "26f8ab163d914fc4b11b81417485b335"
FIXTURE = Path(__file__).parent / "fixtures/phase10"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def load_events(directory):
    path = directory / "chaos.json"
    raw = path.read_bytes()
    events = json.loads(raw)
    require(isinstance(events, list) and 9 <= len(events) <= 100, "Fixture must contain 9–100 events")
    ids = [row["event_id"] for row in events]
    require(len(ids) == len(set(ids)) and all(re.fullmatch(r"evt_[a-zA-Z0-9_-]{8,64}", eid) for eid in ids),
            "Fixture event IDs must be unique and valid")
    require({row["event_type"] for row in events} == {"product_view", "search_query", "add_to_cart"}
            and {row["user_id"] for row in events} == {"chaos_user"}
            and {row["session_id"] for row in events} == {"chaos_session"}
            and all(row["payload"].get("product_id") == "chaos_product"
                    for row in events if row["event_type"] != "search_query"),
            "Fixture must target the isolated feature probe")
    return events, sha256(raw).hexdigest()


def inspect(*args):
    from collect_core import shell
    return json.loads(shell("docker", *args).stdout)


def preflight(project):
    from collect_core import disk, shell
    require(PROJECT.fullmatch(project), "Use a new project name beginning with chaos- or phase10-chaos-")
    require(not os.getenv("DOCKER_CONTEXT") and not os.getenv("DOCKER_HOST"), "Chaos requires the default local Docker socket")
    context = inspect("context", "inspect")
    require(len(context) == 1 and context[0]["Endpoints"]["docker"]["Host"] == "unix:///var/run/docker.sock",
            "Chaos requires the local Unix Docker endpoint")
    disk("/", 400)
    label = f"label=com.docker.compose.project={project}"
    for command, args in (("container", ["ls", "-aq"]), ("network", ["ls", "-q"]), ("volume", ["ls", "-q"])):
        require(not shell("docker", command, *args, "--filter", label).stdout.strip(), "Project already exists")
    require(not shell("docker", "network", "ls", "-q", "--filter", f"name=^{project}_default$").stdout.strip(),
            "Project network already exists")
    for volume in VOLUMES:
        require(not shell("docker", "volume", "ls", "-q", "--filter", f"name=^{project}_{volume}$").stdout.strip(),
                "Project volume already exists")


def configure(stack, project, gate_directory, jar):
    from collect_core import ROOT
    stack.project = project
    stack.db = project.replace("-", "_")
    stack.network = f"{project}_default"
    stack.jar = jar.resolve()
    stack.env.update(BENCH_DB=stack.db, BENCH_JAR=str(stack.jar), CHAOS_CONTROL=str(gate_directory))
    stack.compose = ("docker", "compose", "--env-file", "/dev/null", "-p", project,
                     "-f", str(ROOT / "benchmarks/compose.core.yml"), "-f", str(ROOT / "benchmarks/chaos.compose.yml"))


def verify_isolation(stack, gate_directory):
    from collect_core import shell
    require(PROJECT.fullmatch(stack.project) and stack.db == stack.project.replace("-", "_")
            and stack.lake.resolve().is_relative_to(stack.evidence.resolve()) and not stack.lake.is_symlink(),
            "Invalid project, DB or lake")
    ids = stack.call("ps", "-aq").splitlines()
    require(bool(ids), "No project containers found")
    members = inspect("inspect", *ids)
    roles = {}
    for member in members:
        labels = member["Config"]["Labels"]
        role = labels.get("com.docker.compose.service")
        require(labels.get("com.docker.compose.project") == stack.project and role in ROLE_NAMES and role not in roles,
                "Unexpected container identity")
        roles[role] = member
    require(set(roles) == ROLE_NAMES, "Project roles are incomplete")
    net = inspect("network", "inspect", stack.network)[0]
    require(net.get("Labels", {}).get("com.docker.compose.project") == stack.project
            and net["Driver"] == "bridge" and not net["Attachable"] and net["Scope"] == "local",
            "Unexpected network ownership")
    configured = set(net["Containers"])
    require(configured == {member["Id"] for member in members if member["State"]["Running"]},
            "Network contains unapproved endpoints")
    allowed_paths = {
        "ingestion-serving-api": {"/app/app.jar": (stack.jar, False), "/chaos-control": (gate_directory, False)},
        "mongo-init": {"/scripts": (stack.source / "infra/mongo", False)},
        "cdc-hot-consumer": {"/bench-src": (stack.source / "services/cdc-consumers/src", False)},
        "cdc-cold-consumer": {"/bench-src": (stack.source / "services/cdc-consumers/src", False),
                              "/data/lake": (stack.lake, True)},
    }
    for role, member in roles.items():
        if member["State"]["Running"]:
            require(set(member["NetworkSettings"]["Networks"]) == {stack.network}, "Container has a shared network")
        bindings = member["HostConfig"]["PortBindings"] or {}
        require((role == "ingestion-serving-api" and set(bindings) == {"8080/tcp"}
                 and all(p["HostIp"] == "127.0.0.1" for p in bindings["8080/tcp"]))
                or (role != "ingestion-serving-api" and not bindings), "Unexpected published port")
        mounts = {mount["Destination"]: mount for mount in member["Mounts"]}
        expected = {dest for service, dest in VOLUMES.values() if service == role} | allowed_paths.get(role, {}).keys()
        require(set(mounts) == expected, "Unexpected mount destinations")
        for dest, (source, writable) in allowed_paths.get(role, {}).items():
            mount = mounts[dest]
            require(mount["Type"] == "bind" and Path(mount["Source"]).resolve() == source.resolve()
                    and mount["RW"] == writable, "Unexpected bind mount")
        env = dict(item.split("=", 1) for item in member["Config"]["Env"])
        if role in ("ingestion-serving-api", "cdc-hot-consumer", "cdc-cold-consumer"):
            require(env["MONGO_URI"].startswith(f"mongodb://mongodb:27017/{stack.db}?replicaSet=rs0&")
                    and env.get("REDIS_HOST", "redis") == "redis" and env.get("REDIS_PORT", "6379") == "6379"
                    and env["REDIS_KEY_PREFIX"] == "bench:", "Unexpected MongoDB or Redis endpoint")
            if role.startswith("cdc-"):
                require(env["MONGO_DB"] == stack.db, "CDC is configured for a shared database")
        if role == "mongo-init":
            require(env["MONGO_DB"] == stack.db, "Initialization targets a shared database")
    for volume, (role, destination) in VOLUMES.items():
        name = f"{stack.project}_{volume}"
        mount = next(m for m in roles[role]["Mounts"] if m["Destination"] == destination)
        require(mount["Type"] == "volume" and mount["Name"] == name and mount["RW"], "Unexpected volume")
        actual = inspect("volume", "inspect", name)[0]
        require(actual.get("Labels", {}).get("com.docker.compose.project") == stack.project,
                "Unexpected volume ownership")
        owners = shell("docker", "ps", "-a", "--no-trunc", "-q", "--filter", f"volume={name}").stdout.splitlines()
        require(set(owners) == {roles[role]["Id"]}, "Volume is attached to another container")
    redis_info = stack.redis("INFO", "replication")
    require(re.search(r"(?m)^role:master\r?$", redis_info)
            and re.search(r"(?m)^connected_slaves:0\r?$", redis_info), "Isolated Redis must be standalone")
    require(stack.mongo("db.getName()") == stack.db, "MongoDB diagnostic is connected to the wrong database")
    return {key: member["Id"] for key, member in roles.items()}


def verify(stack, fixture, gate_directory):
    """Run both faults after authenticating every destructive boundary."""
    from collect_core import encoded, epoch_ms, shell, wait_for
    sent = {}
    recovery_gate = gate_directory / "rebuilding"
    events, fixture_sha = load_events(fixture)
    first, second = len(events) // 3, 2 * (len(events) // 3)

    def api_ready():
        try:
            return json.loads(stack.http("/actuator/health"))["status"] == "UP"
        except (OSError, URLError, ValueError):
            return False

    def send(index, row):
        row = {**row, "event_timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds")}
        trace = TRACE if index == 0 else sha256(row["event_id"].encode()).hexdigest()[:32]
        req = Request(f"{stack.api}/api/v1/events", data=encoded(row),
                      headers={"Content-Type": "application/json", "X-Trace-Id": trace})
        with urlopen(req, timeout=5) as response:
            data = json.load(response)
            require(response.status == 202 and data["status"] == "ACCEPTED"
                    and response.headers["X-Trace-Id"] == trace, "Trace or ingestion acknowledgement differs")
        sent[row["event_id"]] = row

    def load_across(pool, rows):
        started, resume = threading.Event(), threading.Event()

        def run():
            send(*rows[0])
            started.set()
            require(resume.wait(25), "Fault did not release load")
            for item in rows[1:]:
                time.sleep(.14)
                send(*item)

        pending = pool.submit(run)
        require(started.wait(5), "Load never reached the ingestion API")
        return pending, resume

    def mongo_events():
        return {row["event_id"]: row for row in stack.mongo(
            "db.events.find({},{_id:0,event_id:1,ingested_at:1,trace_id:1}).toArray()")}

    def bronze_rows():
        return [json.loads(line) for path in stack.lake.glob("bronze/ingest_date=*/*.jsonl")
                for line in path.read_bytes().splitlines()]

    def checkpoint():
        return {doc["_id"]: doc for doc in stack.mongo("""db.cdc_checkpoints.find().toArray().map(d => ({
            ...d, last_cluster_time: EJSON.serialize(d.last_cluster_time)
        }))""")}

    def sink_boundary():
        def ready():
            if not sent.keys() <= {row["event_id"] for row in bronze_rows()}:
                return False
            if not sent.keys() <= stack.hot_times(sent).keys():
                return False
            cps = checkpoint()
            return len(cps) == 2 and all(cp["last_event_id"] == next(reversed(sent)) for cp in cps.values())
        wait_for(ready, 30, "both CDC sinks and checkpoint")

    def expected():
        count = lambda event_type: sum(row["event_type"] == event_type for row in sent.values())
        views, search, carts = (count(kind) for kind in ("product_view", "search_query", "add_to_cart"))
        return {"total_views_1h": views, "search_count_1h": search, "cart_add_count_24h": carts}, {
            "view_count_1h": views, "cart_count_1h": carts, "view_to_cart_rate_1h": round(carts / views, 4)}

    def api_parity(cutoff):
        query = f"?as_of={cutoff}"
        actual = [json.loads(stack.http(f"/api/v1/features/{path}{query}"))["features"]
                  for path in ("users/chaos_user", "products/chaos_product")]
        return sum(got != exp for got, exp in zip(actual, expected(), strict=True))

    def status(path):
        try:
            with urlopen(stack.api + path, timeout=4) as response:
                return response.status
        except HTTPError as error:
            return error.code

    def ready_checkpoint():
        return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    stack.call("up", "-d", "--pull", "never", "--wait", "mongodb", "redis")
    stack.call("up", "-d", "--pull", "never", "ingestion-serving-api", "cdc-hot-consumer", "cdc-cold-consumer")
    endpoint = stack.call("port", "ingestion-serving-api", "8080")
    require(re.fullmatch(r"127\.0\.0\.1:[0-9]+", endpoint), "API is not published on a dedicated loopback port")
    stack.api = f"http://{endpoint}"
    wait_for(api_ready, 55, "Chaos API")
    try:
        wait_for(lambda: all("Change Stream" in stack.call("logs", "--no-color", role)
                             for role in ("cdc-hot-consumer", "cdc-cold-consumer")), 20, "CDC streams")
    except RuntimeError as error:
        logs = "\n".join(f"{role}: {stack.call('logs', '--no-color', role)[-2000:]}"
                         for role in ("cdc-hot-consumer", "cdc-cold-consumer"))
        raise RuntimeError(f"{error}\n{logs}") from error
    roles = verify_isolation(stack, gate_directory)
    for item in enumerate(events[:first]):
        send(*item)
    sink_boundary()
    baseline = ready_checkpoint()
    timeline = {"baseline_at": baseline}
    require(api_parity(baseline) == 0, "Baseline exact features differ")
    baseline_mongo = mongo_events()
    primary_id = events[0]["event_id"]
    marker = stack.redis("GET", f"bench:processed:hot:{primary_id}")
    bronze_trace = next(row["trace_id"] for row in bronze_rows() if row["event_id"] == primary_id)
    require(baseline_mongo[primary_id]["trace_id"] == TRACE == bronze_trace == marker.split(":")[0]
            and 0 < int(stack.redis("TTL", f"bench:processed:hot:{primary_id}")) <= 259200
            and f"trace_id={TRACE}" in stack.call("logs", "--no-color", "ingestion-serving-api"),
            "End-to-end trace propagation differs")
    (stack.evidence / "prometheus.txt").write_bytes(stack.http("/actuator/prometheus"))
    require(re.search(r'http_server_requests_seconds_bucket\{[^}]*uri="/api/v1/features/(users|products)/\{[^}]+\}',
                      (stack.evidence / "prometheus.txt").read_text()), "HTTP histogram lacks a route template")
    pre_fault = {event: epoch_ms(doc["ingested_at"]) for event, doc in baseline_mongo.items()}
    lags = sorted(max(0, commit - pre_fault[event]) for event, commit in stack.hot_times(pre_fault).items())
    baseline_cdc = {"hot_p95_lag_ms": lags[math.ceil(.95 * len(lags)) - 1], "hot_samples": len(lags),
                    "cold_missing_event_ids": 0, "dlq_rate": 0.0}

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending, resume = load_across(pool, list(enumerate(events[first:second], start=first)))
        try:
            verify_isolation(stack, gate_directory)
            recovery_gate.touch()
            stack.call("stop", "cdc-hot-consumer")
            durable = mongo_events()
            cutoff = max(doc["ingested_at"] for doc in durable.values())
            require(status("/actuator/health/readiness") == 503 and status("/api/v1/features/users/chaos_user") == 503,
                    "Recovery did not stop reads")
            timeline["redis_flush_sent_at"] = ready_checkpoint()
            start = time.monotonic_ns()
            require(shell("docker", "exec", roles["redis"], "redis-cli", "FLUSHDB").stdout.strip() == "OK",
                    "Isolated Redis flush failed")
            resume.set()
            require(status("/actuator/health/readiness") == 503, "Readiness reopened before rebuilding")
            replay = stack.call("exec", "-T", "cdc-cold-consumer", "python", "-m", "cdc.rebuild_redis",
                                "--prefix", "bench:", "--ingest-cutoff", cutoff)
            rebuild = json.loads(replay.splitlines()[-1])
            require(rebuild["events_replayed"] == len(durable), "Rebuild crossed its durable cutoff")
            pending.result(timeout=20)
            stack.call("start", "cdc-hot-consumer")
            sink_boundary()
            require(status("/actuator/health/readiness") == 503, "Readiness reopened before catch-up")
            recovery_cutoff = ready_checkpoint()
            anchor_ms = epoch_ms(recovery_cutoff)
            user, product = expected()
            for key, window, count in (
                ("user:chaos_user:views", 3600000, user["total_views_1h"]),
                ("user:chaos_user:searches", 3600000, user["search_count_1h"]),
                ("user:chaos_user:cart_adds", 86400000, user["cart_add_count_24h"]),
                ("product:chaos_product:views", 3600000, product["view_count_1h"]),
                ("product:chaos_product:cart_adds", 3600000, product["cart_count_1h"]),
            ):
                got = stack.redis("ZCOUNT", "bench:feature:" + key, str(anchor_ms - window), str(anchor_ms))
                require(int(got) == count, "Redis features do not match the fixture while recovery is gated")
            recovery_gate.unlink()
        finally:
            resume.set()
        recovered_parity = api_parity(recovery_cutoff)
        require(status("/actuator/health/readiness") == 200 and recovered_parity == 0, "Recovery parity or readiness differs")
        mttr = (time.monotonic_ns() - start) / 1_000_000
        timeline["redis_recovery_verified_at"] = ready_checkpoint()

        pending, resume = load_across(pool, list(enumerate(events[second:], start=second)))
        try:
            verify_isolation(stack, gate_directory)
            before = checkpoint()
            stack.call("stop", "cdc-hot-consumer", "cdc-cold-consumer")
            stopped = checkpoint()
            timeline["workers_stopped_at"] = ready_checkpoint()
            resume.set()
            during = events[second + 1]["event_id"]
            wait_for(lambda: during in sent, 10, "ingestion with both workers stopped")
            require(all(cp["last_event_id"] != during for cp in stopped.values()),
                    "Workers did not miss any live delivery")
            stack.call("start", "cdc-hot-consumer", "cdc-cold-consumer")
            pending.result(timeout=20)
            sink_boundary()
        finally:
            resume.set()

    after = checkpoint()
    timeline["workers_caught_up_at"] = ready_checkpoint()
    require(set(stopped) == set(after) == {"cdc-hot-consumer", "cdc-cold-consumer"},
            "Both CDC checkpoints must be recorded")
    for role, old in stopped.items():
        token_sha = sha256(encoded(old["resume_token"]).rstrip(b"\n")).hexdigest()
        require(f'"resume_token_sha256": "{token_sha}"' in stack.call("logs", "--no-color", role),
                "Worker did not use its recorded resume token")
        position = lambda doc: tuple(doc["last_cluster_time"]["$timestamp"][key] for key in ("t", "i"))
        require(position(after[role]) > position(old) >= position(before[role]), "CDC cluster position is discontinuous")

    # Redeliver the actual checkpoint boundary to both sinks without modifying their resume tokens.
    verify_isolation(stack, gate_directory)
    before_duplicate = stack.redis("HGETALL", "bench:cart:active:chaos_session")
    duplicate = """
from pymongo import MongoClient
from redis import Redis
from cdc.config import CdcSettings
from cdc.checkpoints import CheckpointStore, DeadLetterRepository
from cdc.change_stream_runner import ChangeEventRecord
from cdc.hot_sink import HotRedisSink
from cdc.bronze_sink import BronzeArchiveSink
from cdc.logging_utils import get_logger
from cdc.metrics import samples
from pathlib import Path
s = CdcSettings.from_env()
db = MongoClient(s.mongo_uri)[s.mongo_db]
redis = Redis(host=s.redis_host, port=s.redis_port, decode_responses=True)
checkpoints = CheckpointStore(db)
dlq = DeadLetterRepository(db)
log = get_logger('chaos-redelivery')
for role in ('cdc-hot-consumer', 'cdc-cold-consumer'):
    cp = db.cdc_checkpoints.find_one({'_id': role})
    record = ChangeEventRecord(cp['resume_token'], cp['last_cluster_time'],
                               db.events.find_one({'event_id': cp['last_event_id']}))
    if role == 'cdc-hot-consumer':
        sink = HotRedisSink(db, redis, checkpoints, dlq, log, key_prefix='bench:', commit_checkpoints=False)
    else:
        sink = BronzeArchiveSink(db, s.bronze_dir, checkpoints, dlq, log)
    sink.handle_change(record)
    sink.flush()
print(samples(db, redis, Path('/data/lake/iceberg/dq-report.json'), 'bench:'))
"""
    exporter = stack.call("exec", "-T", "cdc-cold-consumer", "python", "-c", duplicate)
    (stack.evidence / "exporter.txt").write_text(exporter + "\n")
    require("clickstream_exporter_redis_up 1" in exporter and "clickstream_cdc_cold_lag_seconds" in exporter,
            "Live exporter metrics are missing")
    final_rows = bronze_rows()
    final_ids = {row["event_id"] for row in final_rows}
    cold_missing = len(sent.keys() - final_ids)
    resume_missing = len(sent.keys() - stack.hot_times(sent).keys())
    duplicates = len(final_rows) - len(final_ids) + int(before_duplicate != stack.redis("HGETALL", "bench:cart:active:chaos_session"))
    parity_errors = api_parity(ready_checkpoint())
    require(sent.keys() == mongo_events().keys() == final_ids and
            not stack.mongo("db.dead_letter_events.countDocuments()"), "Accepted MongoDB and Bronze events diverged")
    require(checkpoint() == after, "Duplicate delivery advanced a checkpoint")
    return {"fixture_sha256": fixture_sha, "redis_rebuild_mttr_ms": mttr,
            "cold_missing_event_ids": cold_missing, "resume_missing_event_ids": resume_missing,
            "post_recovery_parity_discrepancies": recovered_parity + parity_errors,
            "duplicate_side_effects": duplicates, "cdc_outside_fault": baseline_cdc,
            "readiness_during_rebuild": 503, "trace_id": TRACE, "accepted_event_count": len(sent),
            "timeline": timeline,
            "checkpoints": {"before": before, "stopped": stopped, "after": after},
            "durable_ingest_cutoff": cutoff, "rebuild": rebuild, "project": stack.project, "database": stack.db,
            "network": stack.network}


def isolated_run(project, fixture, evidence, source, jar, images):
    from collect_core import Collection, ROOT
    require(PROJECT.fullmatch(project), "Use a new project name beginning with chaos- or phase10-chaos-")
    locks = ROOT / "benchmarks/raw/phase10-locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / project).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        preflight(project)
        evidence.mkdir(parents=True, exist_ok=True)
        gate = evidence / "control"
        gate.mkdir(exist_ok=False)
        stack = Collection(source, evidence, evidence, evidence / "chaos.json", "v2", images, False, 10)
        configure(stack, project, gate, jar)
        try:
            return verify(stack, fixture, gate)
        finally:
            stack.close()


def main(argv=None):
    from collect_core import ROOT, IMAGES, disk, shell, write
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--api-jar", type=Path)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    try:
        fixture = args.fixture.resolve()
        output = args.out.resolve()
        require(not output.is_relative_to(fixture) and not output.is_relative_to(ROOT / "data"),
                "Report output overlaps fixture or live data")
        _, fixture_sha = load_events(fixture)
        preflight(args.project)
        if not args.execute:
            output.parent.mkdir(parents=True, exist_ok=True)
            write(output, {"status": "PREFLIGHT", "project": args.project, "fixture_sha256": fixture_sha})
            return 0

        def interrupted(*_):
            raise KeyboardInterrupt()

        signal.signal(signal.SIGTERM, interrupted)
        output.parent.mkdir(parents=True, exist_ok=True)
        (ROOT / "benchmarks/raw").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="phase10-build-", dir=ROOT / "benchmarks/raw") as tmp:
            jar = args.api_jar
            if jar is None:
                source = Path(tmp) / "api"
                shutil.copytree(ROOT / "services/ingestion-serving-api", source, ignore=shutil.ignore_patterns("target"))
                shell("docker", "run", "--rm", "--pull=never", "--memory", "768m", "--cpus", "2",
                      "-v", "maven_repo_cache:/root/.m2", "-v", f"{source}:/app", "-w", "/app",
                      "-e", f"BUILD_OWNER={os.getuid()}:{os.getgid()}", IMAGES["maven"], "sh", "-c",
                      """trap '[ ! -e target ] || chown -R "$BUILD_OWNER" target' EXIT; mvn -B -Dmaven.test.skip=true package""")
                jar = next((source / "target").glob("*.jar"))
            require(jar is not None and jar.is_file(), "API JAR is missing")
            disk("/", 380)
            report = isolated_run(args.project, fixture, output.parent / f"{output.stem}-evidence", ROOT, jar, IMAGES)
        cdc = report["cdc_outside_fault"]
        passed = (report["redis_rebuild_mttr_ms"] <= 60000 and cdc["hot_p95_lag_ms"] < 1000
                  and all(report[key] == 0 for key in ("cold_missing_event_ids", "resume_missing_event_ids",
                                                      "post_recovery_parity_discrepancies", "duplicate_side_effects")))
        write(output, {**report, "status": "PASS" if passed else "FAIL"})
        return 0 if passed else 1
    except (OSError, ValueError, RuntimeError, KeyboardInterrupt) as error:
        print(f"Chaos verification stopped: {error}", file=os.sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
