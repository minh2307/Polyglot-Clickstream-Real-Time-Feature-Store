import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from chaos import FIXTURE, load_events, main, preflight, verify, verify_isolation
from collect_core import Collection, IMAGES


class Phase10Tests(TestCase):
    def test_cdc_timeout_includes_worker_logs(self):
        def call(*args):
            return "127.0.0.1:8080" if args[0] == "port" else "PermissionError: bronze" if args[0] == "logs" else ""

        stack = SimpleNamespace(call=call, http=lambda _: b'{"status":"UP"}')
        with TemporaryDirectory() as directory, patch("collect_core.wait_for", side_effect=[True, RuntimeError("Timed out waiting for CDC streams")]):
            with self.assertRaisesRegex(RuntimeError, "PermissionError: bronze"):
                verify(stack, FIXTURE, Path(directory))

    def test_cold_consumer_uses_lake_owner(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            stack = Collection(FIXTURE.parents[2], root, root, root / "report.json", "v2", IMAGES, False, 10)
            self.assertEqual(stack.env["BENCH_LAKE_OWNER"], f"{os.getuid()}:{os.getgid()}")
            compose = (FIXTURE.parents[2] / "benchmarks/compose.core.yml").read_text()
            self.assertIn('user: "${BENCH_LAKE_OWNER:-1000:1000}"', compose)

    def test_preflight_rejects_shared_project_names_before_accessing_docker(self):
        with patch("chaos.inspect", side_effect=AssertionError("Docker must not be contacted")):
            for name in ("default", "clickstream", "../../chaos-test", "chaos-", "phase10-chaos-"):
                with self.assertRaisesRegex(RuntimeError, "new project"):
                    preflight(name)

    def test_preflight_never_executes_fault_or_build(self):
        with TemporaryDirectory() as directory, patch("chaos.preflight"), \
                patch("chaos.isolated_run", side_effect=AssertionError("fault executed")):
            output = Path(directory) / "report.json"
            self.assertEqual(main(["--project", "phase10-chaos-qa", "--fixture", str(FIXTURE),
                                   "--out", str(output)]), 0)
            self.assertEqual(json.loads(output.read_text())["status"], "PREFLIGHT")

    def test_rejects_output_under_live_data_before_preflight(self):
        output = FIXTURE.parents[2] / "data/lake/unsafe-chaos.json"
        with patch("chaos.preflight", side_effect=AssertionError("Preflight must not run")):
            self.assertEqual(main(["--project", "phase10-chaos-qa", "--fixture", str(FIXTURE),
                                   "--out", str(output)]), 2)
        self.assertFalse(output.exists())

    def test_rejects_default_lake_before_inspecting_containers(self):
        root = FIXTURE.parents[2]
        stack = SimpleNamespace(project="phase10-chaos-qa", db="phase10_chaos_qa",
                                lake=root / "data/lake", evidence=root / "benchmarks/raw")
        with patch("chaos.inspect", side_effect=AssertionError("Docker must not be contacted")):
            with self.assertRaisesRegex(RuntimeError, "Invalid project, DB or lake"):
                verify_isolation(stack, root / "benchmarks/raw/control")

    def test_rejects_shared_network_endpoint_and_volume(self):
        from copy import deepcopy

        with TemporaryDirectory() as directory:
            root = Path(directory)
            project = "phase10-chaos-qa"
            db = "phase10_chaos_qa"
            network = project + "_default"
            roles = ("mongodb", "redis", "mongo-init", "ingestion-serving-api",
                     "cdc-hot-consumer", "cdc-cold-consumer")
            gate = root / "control"
            stack = SimpleNamespace(project=project, db=db, network=network, evidence=root,
                                    lake=root / "lake", source=root, jar=root / "app.jar",
                                    call=lambda *args: "\n".join(roles),
                                    redis=lambda *args: "role:master\nconnected_slaves:0\n",
                                    mongo=lambda *args: db)
            mounts = {
                "mongodb": [("/data/db", "mongo_data"), ("/data/configdb", "mongo_config")],
                "redis": [("/data", "redis_data")],
                "mongo-init": [("/scripts", root / "infra/mongo")],
                "ingestion-serving-api": [("/app/app.jar", stack.jar), ("/chaos-control", gate)],
                "cdc-hot-consumer": [("/bench-src", root / "services/cdc-consumers/src")],
                "cdc-cold-consumer": [("/bench-src", root / "services/cdc-consumers/src"),
                                      ("/data/lake", stack.lake)],
            }

            def member(role):
                env = [f"MONGO_URI=mongodb://mongodb:27017/{db}?replicaSet=rs0&safe=true",
                       "REDIS_HOST=redis", "REDIS_PORT=6379", "REDIS_KEY_PREFIX=bench:", f"MONGO_DB={db}"]
                named = {"mongo_data", "mongo_config", "redis_data"}
                return {"Id": role, "State": {"Running": True},
                        "Config": {"Labels": {"com.docker.compose.project": project,
                                              "com.docker.compose.service": role}, "Env": env},
                        "NetworkSettings": {"Networks": {network: {}}},
                        "HostConfig": {"PortBindings": {"8080/tcp": [{"HostIp": "127.0.0.1"}]}
                                       if role == "ingestion-serving-api" else {}},
                        "Mounts": [{"Destination": dest, "Type": "volume" if source in named else "bind",
                                    "Name": project + "_" + source if source in named else "",
                                    "Source": str(source), "RW": dest == "/data/lake" or source in named}
                                   for dest, source in mounts[role]]}

            original = [member(role) for role in roles]

            def inspect_fake(*args):
                if args[0] == "inspect":
                    return current
                if args[0] == "network":
                    return [{"Labels": {"com.docker.compose.project": project}, "Driver": "bridge",
                             "Attachable": False, "Scope": "local", "Containers": {role: {} for role in roles}}]
                if args[0] == "volume":
                    return [{"Labels": {"com.docker.compose.project": project}}]
                raise AssertionError(args)

            def shell_fake(*args):
                volume = args[-1].removeprefix("volume=").removeprefix(project + "_")
                return SimpleNamespace(stdout={"mongo_data": "mongodb\n", "mongo_config": "mongodb\n",
                                               "redis_data": "redis\n"}[volume])

            with patch("chaos.inspect", side_effect=inspect_fake), patch("collect_core.shell", side_effect=shell_fake):
                current = deepcopy(original)
                self.assertEqual(set(verify_isolation(stack, gate)), set(roles))
                for change, message in ((lambda rows: rows[3]["NetworkSettings"]["Networks"].update(shared={}),
                                         "shared network"),
                                        (lambda rows: rows[3]["Config"]["Env"].__setitem__(0,
                                            "MONGO_URI=mongodb://mongodb:27017/clickstream_db?replicaSet=rs0&safe=true"),
                                         "MongoDB or Redis endpoint"),
                                        (lambda rows: rows[3]["Config"]["Env"].__setitem__(1,
                                            "REDIS_HOST=shared-redis"), "MongoDB or Redis endpoint"),
                                        (lambda rows: rows[1]["Mounts"][0].update(Name="redis_data"),
                                         "Unexpected volume")):
                    current = deepcopy(original)
                    change(current)
                    with self.assertRaisesRegex(RuntimeError, message):
                        verify_isolation(stack, gate)

    def test_fixture_and_dashboard_cover_required_metrics(self):
        rows, digest = load_events(FIXTURE)
        self.assertEqual(len(rows), 15)
        self.assertRegex(digest, r"^[a-f0-9]{64}$")
        root = FIXTURE.parents[2] / "infra/monitoring"
        dashboard = json.loads((root / "dashboards/clickstream.json").read_text())
        expressions = " ".join(target["expr"] for panel in dashboard["panels"] for target in panel["targets"])
        for name in ("histogram_quantile(0.5", "histogram_quantile(0.95", "histogram_quantile(0.99",
                     "http_server_requests_seconds_bucket", "clickstream_cdc_hot_lag_seconds",
                     "clickstream_dq_quarantine_rate", "clickstream_redis_oom_errors_total"):
            self.assertIn(name, expressions)
        self.assertNotRegex(expressions, r"(?:user|session|event|trace)_id")
