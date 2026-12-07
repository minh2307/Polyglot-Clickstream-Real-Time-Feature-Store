import copy
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from contextlib import redirect_stderr
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from collect_core import bronze_index, canonical_bronze, lake_replay_fixture, memory_bytes, memory_metrics, mock_record, verify_paired_lake, write_warm_batch
from compare_releases import ROLES, ROUTES, main, sha256


class BenchmarkTests(unittest.TestCase):
    def test_v2_low_pause_jvm_opts_and_keepalive_warmup_burst(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading
        from collect_core import Collection, IMAGES

        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            v1_ev, v2_ev = root / "v1", root / "v2"
            v1_ev.mkdir(); v2_ev.mkdir()
            v1_stack = Collection(root, root, v1_ev, root / "v1.json", "v1", IMAGES, False, 10)
            v2_stack = Collection(root, root, v2_ev, root / "v2.json", "v2", IMAGES, False, 10)
            self.assertEqual(v1_stack.env["BENCH_JAVA_OPTS"], "-Xms256m -Xmx512m -XX:+UseG1GC")
            self.assertIn("-XX:MaxGCPauseMillis=20", v2_stack.env["BENCH_JAVA_OPTS"])
            self.assertIn("-XX:CICompilerCount=2", v2_stack.env["BENCH_JAVA_OPTS"])

            counts = {"single": 0, "batch": 0, "trending": 0, "user": 0, "product": 0}
            lock = threading.Lock()

            class Handler(BaseHTTPRequestHandler):
                protocol_version = "HTTP/1.1"
                def log_message(self, *_args): pass
                def do_POST(self):
                    length = int(self.headers.get("Content-Length", "0"))
                    self.rfile.read(length)
                    if self.path == "/api/v1/events":
                        with lock: counts["single"] += 1
                        body = b'{"status":"DUPLICATE_IGNORED"}'
                        self.send_response(200)
                    else:
                        with lock: counts["batch"] += 1
                        body = b'{"accepted_count":0,"duplicate_count":2}'
                        self.send_response(202)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                def do_GET(self):
                    if self.path.startswith("/api/v1/trending/"):
                        with lock: counts["trending"] += 1
                    elif self.path.startswith("/api/v1/features/users/"):
                        with lock: counts["user"] += 1
                    elif self.path.startswith("/api/v1/features/products/"):
                        with lock: counts["product"] += 1
                    body = b'{}'
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                v2_stack.api = f"http://127.0.0.1:{server.server_port}"
                plan = {
                    "anchor": "2026-12-06T00:00:00Z",
                    "users": ["u1", "u2"],
                    "products": ["p1", "p2"],
                    "warm": [{"event_id": "evt_warm_001"}, {"event_id": "evt_warm_002"}],
                }
                v2_stack.warmup_http_burst(plan, workers=2, rounds_per_worker=10, batch_workers=1, batch_rounds=3)
                self.assertEqual(counts, {"single": 20, "batch": 3, "trending": 20, "user": 20, "product": 20})
            finally:
                server.shutdown()
                server.server_close()

    def test_spark_startup_tuning_applies_only_to_v2(self):
        from collect_core import Collection
        for release, heap, partitions in (("v1", "1280m", "8"), ("v2", "768m", "2")):
            collection = Collection.__new__(Collection)
            collection.source = collection.lake = collection.evidence = self.directory
            collection.release, collection.iceberg = release, release == "v2"
            collection.images = {"spark": "spark-image"}
            collection.network, collection.project, collection.one_shot = "network", "project", set()
            with patch("collect_core.disk"), patch("collect_core.shell", return_value=SimpleNamespace(
                    stdout="{}", stderr="")) as execute:
                collection.etl("spark", "--step", "all")
            args = execute.call_args.args
            self.assertIn(f"SPARK_DRIVER_MEMORY={heap}", args)
            self.assertIn(f"SPARK_SHUFFLE_PARTITIONS={partitions}", args)

    def test_increment_counts_subtract_warm_rows_in_the_engine_reporting_scope(self):
        from collect_core import incremental_silver_count
        warm = [{'event_timestamp': '2026-12-01T12:00:00Z'},
                {'event_timestamp': '2026-12-05T00:30:00+01:00'},
                {'event_timestamp': '2026-12-05T12:00:00Z'}]
        initial = {'valid_rows_deduped': 3}
        incremental = {'valid_rows_deduped': 6, 'written_event_dates': ['2026-12-04']}
        self.assertEqual(incremental_silver_count(incremental, initial, warm, iceberg=False), 5)
        self.assertEqual(incremental_silver_count({**incremental, 'valid_rows_deduped': 8}, initial,
                                                  warm, iceberg=True), 5)

    def test_lake_history_is_deterministic_distinct_and_outside_current_windows(self):
        from collect_core import lake_history_batches
        from datetime import datetime
        warm = [{'event_id': 'evt_history_source_01', 'session_id': 'session', 'user_id': 'user',
                 'event_timestamp': '2026-12-05T00:00:01Z', 'payload': {'order_id': 'order'}}]
        warm.append(dict(warm[0], event_id='evt_history_source_02', session_id='session_two',
                         payload={'order_id': 'order_two'}))
        anchor = '2026-12-05T00:01:00Z'
        history = lake_history_batches(warm, anchor)
        self.assertEqual(history, lake_history_batches(warm, anchor))
        self.assertEqual(len(history), 4)
        ids, sessions, orders = set(), set(), set()
        for batch in history:
            row = batch['events'][0]
            self.assertGreater((datetime.fromisoformat(anchor)-datetime.fromisoformat(batch['as_of'])).total_seconds(), 86400)
            ids.add(row['event_id']); sessions.add(row['session_id']); orders.add(row['payload']['order_id'])
            self.assertEqual(row['ingested_at'], batch['as_of'])
        self.assertEqual((len(ids), len(sessions), len(orders)), (4, 4, 4))
        self.assertNotIn(warm[0]['event_id'], ids)
        self.assertNotIn('ingested_at', warm[0])
        self.assertEqual(history, lake_history_batches(list(reversed(warm)), anchor))

    def test_lake_history_plan_hashes_full_core_days_without_inlining_them_for_k6(self):
        from collect_core import digest, fixture, lake_history_batches
        root = Path(__file__).resolve().parents[2]
        sys.path.insert(0, str(root / 'tools/simulator/src'))
        from simulator.cli import main as generate
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            self.assertEqual(generate(['--events', '2000', '--seed', '4207', '--users', '10',
                                      '--dirty-rate', '.04', '--late-rate', '.1', '--duplicate-ratio', '.05',
                                      '--base-time', '2026-12-05T12:00:00Z', '--output', str(directory/'events.jsonl')]), 0)
            plan, workload, _ = fixture(directory, False, 8)
            seeds = [*plan['warm'], *plan['mixed'],
                     *(row for batch in plan['batch'] for row in batch),
                     *(row for batch in plan['batch100'] for row in batch)]
            generated = lake_history_batches(seeds, plan['anchor'])
            for declared, batch in zip(plan['lake_history_batches'], generated, strict=True):
                self.assertNotIn('events', declared)
                self.assertEqual(declared, dict(as_of=batch['as_of'], event_count=len(batch['events']),
                                                sha256=digest(batch['events'])))
                self.assertEqual(len(batch['events']), len({row['event_id'] for row in seeds}))
                self.assertEqual(len({row['event_id'] for row in batch['events']}), len(batch['events']))
            self.assertEqual(workload['plan_sha256'], digest(plan))

    def test_warm_microbatches_preserve_committed_archive_index_prefix(self):
        with TemporaryDirectory() as temporary:
            lake = Path(temporary)
            partition = lake / "bronze/ingest_date=2026-12-05"
            partition.mkdir(parents=True)
            previous = []
            rows = [{"event_id": i} for i in range(100)]
            for batch in range(4):
                write_warm_batch(partition, rows, batch, 4)
                current = bronze_index(lake)
                self.assertEqual(current[:-1], previous)
                self.assertEqual(current[-1]["event_count"], 25)
                previous = current

    def test_paired_lake_checks_both_files_in_core_and_streaming_directories(self):
        with TemporaryDirectory() as temporary:
            for names in (("v1-1", "v2-1"), ("v1-50-1", "v2-50-1")):
                directories = [Path(temporary) / name for name in names]
                for directory in directories:
                    directory.mkdir()
                    (directory / "bronze-inputs.json").write_text("[]")
                    (directory / "cutover.json").write_text('{}')
                verify_paired_lake(directories)
                (directories[1] / "bronze-inputs.json").write_text('[1]')
                with self.assertRaisesRegex(ValueError, "Bronze input bytes differ"):
                    verify_paired_lake(directories)
                (directories[1] / "bronze-inputs.json").write_text('[]')
                (directories[1] / "cutover.json").write_text('{"revenue":1}')
                with self.assertRaisesRegex(ValueError, "cutover differs"):
                    verify_paired_lake(directories)

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        raw = self.directory / "raw.json"
        raw.write_text("{}")
        self.artifact = {"path": raw.name, "sha256": sha256(raw)}
        self.paths = {release: self.directory / f"{release}.json" for release in ("v1", "v2")}
        self.markdown = self.directory / "comparison.md"
        self.baselines = {release: self.baseline(release) for release in self.paths}

    def baseline(self, release):
        result = mock_record("Baseline")
        result.update(schema_version=1, release=release)
        suite = mock_record("Suite")
        suite.update(name="core", runs=[])
        suite["workload"].update(mixed_vus=8, batch_vus=2, batch_size=50)
        suite["environment"]["per_role_limits"] = {role: {"cpus": 1, "ram_bytes": 10**9} for role in ROLES}
        for i in range(3):
            run = mock_record("Run")
            run["index"] = i
            second = 2 * i + ((release == "v2") ^ (i % 2))
            run["started_at"] = f"2026-12-03T13:42:{second:02d}Z"
            run["k6_batch_slo"] = mock_record("K6")
            run["memory"].update(sample_interval_ms=1000, sample_count=3, raw_samples=self.artifact,
                                 peak_by_role_bytes={role: 100 * 1024**2 for role in ROLES}, peak_always_on_bytes=110 * 1024**2)
            if release == "v2":
                run["memory"]["peak_by_role_bytes"][ROLES[0]] = 90 * 1024**2
            for profile in (run["k6"], run["k6_batch_slo"]):
                profile.update(summary_export=self.artifact, batch_events_per_sec=600, combined_events_per_sec=700,
                               http_reqs_per_sec=200)
                for route in ROUTES:
                    p95 = (100 if release == "v1" else 85) if route == "batch_ingest" else 10
                    profile[route].update(samples=1, p50_ms=1, p95_ms=p95, p99_ms=p95 + 1)
            run["spark"]["summary"] = self.artifact
            run["duckdb"].update(exact_parity_passed=True, user_check_count=1, product_check_count=1,
                                 summary=self.artifact, parity=self.artifact)
            run["cdc"]["report"] = self.artifact
            suite["runs"].append(run)
        result["suites"] = [suite]
        return result

    def runs(self, release="v2"):
        return self.baselines[release]["suites"][0]["runs"]

    def run_cli(self, *options):
        for release, baseline in self.baselines.items():
            self.paths[release].write_text(json.dumps(baseline), encoding="utf-8")
        with redirect_stderr(io.StringIO()):
            return main(["--baseline", str(self.paths["v1"]), "--candidate", str(self.paths["v2"]),
                         "--phase", "7", "--out", str(self.markdown), *options])

    def test_passes_exact_kpis_and_writes_signed_markdown(self):
        for run in self.runs():
            run["k6"]["combined_events_per_sec"] = 770
            run["k6"]["http_req_failed_rate"] = 0.001
        self.assertEqual(self.run_cli(), 0)
        report = self.markdown.read_text()
        for field in ("+15.00%", "+10.00%", "N/A (+0.10 đpt)", "SHA-256", "| PASS |"):
            self.assertIn(field, report)

    def test_phase8_targets_and_zero_baseline_recovery(self):
        labels = lake_replay_fixture("2026-12-03T13:42:00Z")
        self.assertEqual(sum(item["eligible"] for item in labels), 10)
        self.assertEqual(len({item["record"]["event_id"] for item in labels}), 12)
        record = labels[0]["record"]
        self.assertEqual(canonical_bronze([dict(record, _id="v1", _cdc_meta={"batch_seq": 5})], record["ingested_at"]),
                         canonical_bronze([dict(record, _id="v2", _cdc_meta={"batch_seq": 6})], record["ingested_at"]))
        for release in self.paths:
            for run in self.runs(release):
                candidate = release == "v2"
                run["spark"].update(incremental_runtime_ms=80 if candidate else 100,
                                    small_active_data_file_count=7 if candidate else 10,
                                    active_data_bytes=95 if candidate else 100, eligible_replay_rows=10,
                                    recovered_rows=9 if candidate else 0, recovery_rate=.9 if candidate else 0)
        self.assertEqual(self.run_cli("--phase", "8"), 0)
        self.assertIn("N/A (+90.00 đpt)", self.markdown.read_text())
        self.runs()[0]["spark"].update(recovered_rows=8, recovery_rate=.8)
        self.assertEqual(self.run_cli("--phase", "8"), 1)
        self.runs()[0]["spark"].update(eligible_replay_rows=0, recovered_rows=0, recovery_rate=None)
        self.assertEqual(self.run_cli("--phase", "8"), 2)

    def phase9_baselines(self):
        from phase9 import search_evidence

        path = Path(__file__).resolve().parents[1] / "fixtures/phase9/search.json"
        fixture = json.loads(path.read_text())
        from unicodedata import normalize

        def corrected(q):
            text = " ".join(normalize("NFKC", q).lower().split())
            return fixture["approved"]["mappings"].get(text, text)

        for release in self.paths:
            candidate = release == "v2"
            search = search_evidence(fixture, corrected if candidate else None)
            summary_file = self.directory / f"{release}-olap.json"
            summary_file.write_text(json.dumps({"paired_search": search}))
            score_file = self.directory / "phase9-score.json"
            score_file.write_text(json.dumps({"pit_probes": 10, "pit_exact_discrepancies": 0,
                                              "model": {"max_probability_delta": .000001}}))
            for run in self.runs(release):
                run["spark"].update(incremental_runtime_ms=80 if candidate else 100,
                                    small_active_data_file_count=7 if candidate else 10,
                                    active_data_bytes=95 if candidate else 100, eligible_replay_rows=10,
                                    recovered_rows=10 if candidate else 0, recovery_rate=1 if candidate else 0)
                zero = search["historical"]["zero_result_searches"]
                run["duckdb"].update(total_searches=26, zero_result_searches=zero, no_result_rate=zero / 26,
                                    summary={"path": summary_file.name, "sha256": sha256(summary_file)})
                if candidate:
                    run["ml"] = {"score_latency": {"samples": 10, "p50_ms": 5, "p95_ms": 10, "p99_ms": 12},
                                 "score_error_rate": 0, "score_contract": {"path": score_file.name, "sha256": sha256(score_file)}}

    def test_phase9_requires_matched_denominator_and_reports_ml_and_search(self):
        self.phase9_baselines()
        self.assertEqual(self.run_cli("--phase", "9"), 0)
        report = self.markdown.read_text()
        for text in ("ONNX max probability delta", "PIT/Redis exact discrepancies", "+66.67%", "+60.00%"):
            self.assertIn(text, report)
        self.runs()[0]["ml"]["score_latency"].update(p95_ms=20, p99_ms=20)
        self.assertEqual(self.run_cli("--phase", "9"), 1)
        self.runs()[0]["duckdb"].update(total_searches=25, zero_result_searches=1, no_result_rate=1 / 25)
        self.assertEqual(self.run_cli("--phase", "9"), 2)

    def test_phase10_checks_mttr_lag_and_each_recovery_integrity_measure(self):
        self.phase9_baselines()
        for run in self.runs():
            run["k6"]["batch_accepted"] = 50
            run["cdc"].update(hot_p95_lag_ms=999, hot_samples=50, accepted_events=50)
            run["chaos"] = dict(redis_rebuild_mttr_ms=60000, cold_missing_event_ids=0, resume_missing_event_ids=0,
                                post_recovery_parity_discrepancies=0, duplicate_side_effects=0, report=self.artifact)
        self.assertEqual(self.run_cli("--phase", "10"), 0)
        self.assertIn("chaos.redis_rebuild_mttr_ms", self.markdown.read_text())
        self.runs()[0]["chaos"]["duplicate_side_effects"] = 1
        self.assertEqual(self.run_cli("--phase", "10"), 1)
        self.runs()[0]["chaos"]["duplicate_side_effects"] = 0
        self.runs()[0]["cdc"]["hot_p95_lag_ms"] = 1000
        self.assertEqual(self.run_cli("--phase", "10"), 1)
        self.runs()[0]["chaos"] = None
        self.assertEqual(self.run_cli("--phase", "10"), 2)

    def test_phase11_defers_on_low_disk_even_with_streaming_suites(self):
        for baseline in self.baselines.values():
            for name in ("streaming-50", "streaming-100"):
                suite = copy.deepcopy(baseline["suites"][0])
                suite["name"] = name
                for run in suite["runs"]:
                    run["k6_batch_slo"] = None
                baseline["suites"].append(suite)
        for release, baseline in self.baselines.items():
            self.paths[release].write_text(json.dumps(baseline), encoding="utf-8")
        errors = io.StringIO()
        with patch("streaming_preflight.shutil.disk_usage", return_value=SimpleNamespace(free=19_000_000_000)), \
                redirect_stderr(errors):
            result = main(["--baseline", str(self.paths["v1"]), "--candidate", str(self.paths["v2"]),
                           "--phase", "11", "--out", str(self.markdown), "--artifact-check", "skip"])
        self.assertEqual(result, 2)
        self.assertIn("DEFERRED", errors.getvalue())
        self.assertFalse(self.markdown.exists())
        with patch("streaming_preflight.shutil.disk_usage", return_value=SimpleNamespace(free=19_000_000_000)):
            self.assertEqual(self.run_cli(), 0)

    def test_phase11_requires_each_tier_throughput_exact_zero_and_matched_offline(self):
        from streaming import ROLE_LIMITS

        self.phase9_baselines()
        for release in self.paths:
            for run in self.runs(release):
                run["k6"]["batch_accepted"] = 50
                run["cdc"].update(accepted_events=50, hot_samples=50, hot_p95_lag_ms=250)
                run["chaos"] = dict(redis_rebuild_mttr_ms=5000, cold_missing_event_ids=0,
                                    resume_missing_event_ids=0, post_recovery_parity_discrepancies=0,
                                    duplicate_side_effects=0, report=self.artifact)
            for tier in (50, 100):
                suite = copy.deepcopy(self.baselines[release]["suites"][0])
                suite["name"] = f"streaming-{tier}"
                suite["workload"].update(mixed_vus=tier * 4 // 5, batch_vus=tier // 5)
                if release == "v2":
                    suite["environment"]["per_role_limits"].update({
                        key: {"cpus": cpu, "ram_bytes": mib * 1024**2}
                        for key, (cpu, mib) in ROLE_LIMITS.items()
                    })
                for run in suite["runs"]:
                    run["k6_batch_slo"] = None
                    run["k6"]["combined_events_per_sec"] = 800 if release == "v2" else 700
                    error = 0 if release == "v2" else 1
                    run["duckdb"].update(trending_mae=error, trending_max_abs_delta=error,
                                         trending_full_silver_mae=1, late_beyond_watermark=1)
                self.baselines[release]["suites"].append(suite)
        with patch("compare_releases.check_streaming", return_value=(True, "READY Phase 11")):
            self.assertEqual(self.run_cli("--phase", "11", "--artifact-check", "skip"), 0)
            v2_high = self.baselines["v2"]["suites"][2]
            for run in v2_high["runs"]:
                run["k6"]["combined_events_per_sec"] = 760
            self.assertEqual(self.run_cli("--phase", "11", "--artifact-check", "skip"), 1)
            v2_high["runs"][0]["duckdb"]["as_of"] = "2026-12-02T00:00:00Z"
            self.assertEqual(self.run_cli("--phase", "11", "--artifact-check", "skip"), 2)

    def test_uses_median_and_does_not_relax_required_kpis(self):
        self.runs()[0]["k6"]["batch_ingest"].update(p95_ms=99, p99_ms=102)
        self.assertEqual(self.run_cli(), 0)
        self.runs()[1]["k6"]["batch_ingest"].update(p95_ms=85.01)
        self.assertEqual(self.run_cli(), 1)

    def test_per_run_slos_override_passing_median_and_jitter(self):
        self.runs()[0]["k6"]["trending"].update(p95_ms=15, p99_ms=18)
        self.assertEqual(self.run_cli(), 1)
        self.runs()[0]["k6"]["trending"].update(p95_ms=10, p99_ms=12)
        self.runs()[0]["k6_batch_slo"]["batch_events_per_sec"] = 499.999
        self.assertEqual(self.run_cli(), 1)
        self.runs()[0]["k6_batch_slo"]["batch_events_per_sec"] = 600
        self.runs()[0]["k6"]["single_accepted"] = 1
        self.assertEqual(self.run_cli(), 1)

    def test_accepts_relative_or_absolute_jitter_only_where_applicable(self):
        for run in self.runs():
            run["k6"]["trending"].update(p95_ms=11)
            run["k6"]["http_reqs_per_sec"] = 190
        self.assertEqual(self.run_cli(), 0)
        self.assertIn("-5.00%", self.markdown.read_text())
        self.assertIn("< 1%", self.markdown.read_text())
        for run in self.runs():
            run["k6"]["trending"].update(p95_ms=11.001, p99_ms=12)
        self.assertEqual(self.run_cli(), 1)

    def test_zero_baseline_requires_absolute_jitter(self):
        for run in self.runs("v1"):
            run["k6"]["trending"].update(p50_ms=0, p95_ms=0, p99_ms=0)
            run["k6"]["single_ingest"].update(p50_ms=0, p95_ms=0, p99_ms=0)
        for run in self.runs():
            run["k6"]["trending"].update(p50_ms=0, p95_ms=1, p99_ms=1)
            run["k6"]["single_ingest"].update(p50_ms=0, p95_ms=0, p99_ms=0)
        self.assertEqual(self.run_cli(), 0)
        for run in self.runs():
            run["k6"]["single_ingest"].update(p95_ms=.001, p99_ms=.001)
        self.assertEqual(self.run_cli(), 1)

    def test_fixture_limits_and_run_order_must_match(self):
        original = copy.deepcopy(self.baselines["v2"])
        for where in ("fixture", "limits", "order", "unpaired"):
            self.baselines["v2"] = copy.deepcopy(original)
            suite = self.baselines["v2"]["suites"][0]
            if where == "fixture":
                suite["workload"]["plan_sha256"] = "f" * 64
            elif where == "limits":
                suite["environment"]["per_role_limits"][ROLES[0]]["cpus"] = 2
            elif where == "order":
                suite["runs"].reverse()
            else:
                suite["runs"][1]["started_at"] = "2026-12-03T13:42:04.500Z"
            self.assertEqual(self.run_cli("--artifact-check", "skip"), 2)

    def test_rejects_incompatible_types_keys_and_inconsistent_rates(self):
        original = copy.deepcopy(self.baselines["v2"])
        for field, value in (("exact_parity_passed", 1), ("no_result_rate", .15),
                             ("total_searches", "1"), ("trending_mae", float("nan")), ("alien_key", 1)):
            self.baselines["v2"] = copy.deepcopy(original)
            self.runs()[0]["duckdb"][field] = value
            self.assertEqual(self.run_cli("--artifact-check", "skip"), 2)

    def test_artifact_modes_missing_digest_mismatch_and_unavailable_phase(self):
        raw = self.directory / "raw.json"
        raw.write_text("tampered")
        self.assertEqual(self.run_cli(), 2)
        raw.unlink()
        self.assertEqual(self.run_cli(), 2)
        self.assertEqual(self.run_cli("--artifact-check", "skip"), 0)
        self.assertEqual(self.run_cli("--artifact-check", "skip", "--phase", "11"), 2)

    def test_memory_uses_same_sample_for_five_role_peak(self):
        values = [{role: 10 * (i == index) + 1 for i, role in enumerate(ROLES)}
                  for index in range(len(ROLES))]
        result = memory_metrics([{"bytes": sample} for sample in values], self.artifact)
        self.assertEqual(result["peak_always_on_bytes"], 15)
        self.assertEqual(sum(result["peak_by_role_bytes"].values()), 55)
        self.assertEqual(memory_bytes("9.5MiB / 2GiB"), 9_961_472)

    def test_smoke_cli_publishes_repeatable_schema_but_cannot_claim_gate(self):
        root = Path(__file__).resolve().parents[2]
        fixture = self.directory / "fixture"
        script = """
import sys
from simulator.cli import main
sys.exit(main(['--seed','42','--events','420','--dirty-rate','.04','--late-rate','.10',
               '--base-time','2026-12-03T13:42:00Z','--output',sys.argv[1]]))
"""
        # The host comparator has no Python dependencies; only simulator's HTTP path imports requests.
        subprocess.run([sys.executable, "-c", script, str(fixture / "events.jsonl")],
                       env={"PYTHONPATH": str(root / "tools/simulator/src")}, check=True)
        cmd = [str(root / "benchmarks/collect_baseline.sh"), "--release", "paired", "--suite", "core",
               "--fixture", str(fixture), "--out", str(self.directory), "--smoke"]
        # A main/PR checkout has the release remote ref, but no local release branch.
        repository = self.directory / "checkout.git"
        subprocess.run(["git", "init", "--bare", "--quiet", str(repository)], check=True)
        subprocess.run(["git", "--git-dir", str(repository), "fetch", "--quiet", "--no-tags", str(root),
                        "HEAD:refs/remotes/origin/release/v2.0", "v1.0.0:refs/tags/v1.0.0"], check=True)
        env = {**os.environ, "GIT_DIR": str(repository)}
        result = subprocess.run(cmd, env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        first = self.paths["v1"].read_bytes()
        subprocess.run(cmd, env=env, check=True)
        self.assertEqual(first, self.paths["v1"].read_bytes())
        with redirect_stderr(io.StringIO()):
            self.assertEqual(main(["--baseline", str(self.paths["v1"]), "--candidate", str(self.paths["v2"]),
                                   "--phase", "7", "--out", str(self.markdown)]), 2)


if __name__ == "__main__":
    unittest.main()
