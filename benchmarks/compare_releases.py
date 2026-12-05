#!/usr/bin/env python3
"""Validate matched SRS §3 baseline files and report the requested release gate."""

import argparse
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import re
from statistics import median
import sys

from streaming_preflight import ROOT, check as check_streaming

SCHEMAS = {
    "Artifact": "path:str sha256:sha",
    "Limits": "cpus:num ram_bytes:uint",
    "Latency": "samples:uint p50_ms:num p95_ms:num p99_ms:num",
    "Workload": """seed:uint events:uint dirty_rate:frac late_rate:frac base_time:utc
        dataset_sha256:sha plan_sha256:sha initial_state_sha256:sha search_queries_sha256:sha
        catalog_sha256:sha mixed_vus:uint batch_vus:uint batch_size:uint warmup_seconds:uint request_timeout_ms:uint""",
    "Env": """host_id:str cpu_model:str os_kernel:str arch:str docker_version:str aggregate_limits:Limits
        per_role_limits:map/Limits tool_image_digests:map/str limiter_mode:str""",
    "K6": """wall_seconds:num http_requests:uint http_reqs_per_sec:num http_req_failed_rate:frac
        checks_pass_rate:frac single_accepted:uint batch_accepted:uint batch_events_per_sec:num
        combined_events_per_sec:num single_ingest:Latency batch_ingest:Latency trending:Latency
        user_features:Latency product_features:Latency summary_export:Artifact""",
    "Spark": """step:str incremental_runtime_ms:num input_files:uint raw_rows:uint valid_rows_deduped:uint
        quarantined_rows:uint duplicate_rows:uint funnel_rows:uint user_feature_rows:uint product_feature_rows:uint
        lake_file_count:uint lake_total_bytes:uint active_data_file_count:uint active_data_bytes:uint
        small_active_data_file_count:uint eligible_replay_rows:uint recovered_rows:uint recovery_rate:frac?
        summary:Artifact""",
    "TrendDelta": "product_id:str online_score:num offline_score:num delta_online_minus_offline:numSigned",
    "DuckDB": """as_of:utc total_searches:uint zero_result_searches:uint no_result_rate:frac?
        exact_parity_passed:bool exact_discrepancy_count:uint user_check_count:uint product_check_count:uint
        trending_deltas:TrendDelta[] trending_mae:num? trending_max_abs_delta:num? late_beyond_watermark:uint?
        trending_full_silver_mae:num? summary:Artifact parity:Artifact""",
    "Memory": "sample_interval_ms:uint sample_count:uint peak_by_role_bytes:map/uint peak_always_on_bytes:uint raw_samples:Artifact",
    "Ml": "score_latency:Latency score_error_rate:frac score_contract:Artifact",
    "Cdc": """hot_p95_lag_ms:num hot_samples:uint accepted_events:uint cold_missing_event_ids:uint
        dlq_event_ids:uint dlq_rate:frac report:Artifact""",
    "Chaos": """redis_rebuild_mttr_ms:num cold_missing_event_ids:uint resume_missing_event_ids:uint
        post_recovery_parity_discrepancies:uint duplicate_side_effects:uint report:Artifact""",
    "Run": "index:uint started_at:utc k6:K6 spark:Spark duckdb:DuckDB memory:Memory k6_batch_slo:K6? cdc:Cdc ml:Ml? chaos:Chaos?",
    "Suite": "name:str workload:Workload environment:Env runs:Run[]",
    "Baseline": "schema_version:uint release:str git_ref:str commit_sha:gitsha release_image_digests:map/str suites:Suite[]",
}
ROUTES = ("single_ingest", "batch_ingest", "trending", "user_features", "product_features")
ROLES = ("ingestion-serving-api", "mongodb", "redis", "cdc-hot-consumer", "cdc-cold-consumer")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def utc(value):
    return (isinstance(value, str) and "T" in value and value.endswith("Z")
            and datetime.fromisoformat(value).utcoffset().total_seconds() == 0)


def validate(value, kind, at, directory, strict):
    check = lambda item, schema, key: validate(item, schema, f"{at}.{key}", directory, strict)
    if kind.endswith("?"):
        if value is not None:
            check(value, kind[:-1], "value")
        return
    if kind.endswith("[]"):
        require(type(value) is list, f"{at} must be an array")
        for index, item in enumerate(value):
            check(item, kind[:-2], index)
        return
    if kind.startswith("map/"):
        require(type(value) is dict and bool(value) and all(value), f"{at} must be a nonempty map")
        for key, item in value.items():
            check(item, kind[4:], key)
        return
    if kind in SCHEMAS:
        fields = dict(part.split(":") for part in SCHEMAS[kind].split())
        require(type(value) is dict and value.keys() == fields.keys(), f"{at} has incompatible fields")
        for key, schema in fields.items():
            check(value[key], schema, key)
        if kind == "Artifact":
            path = Path(value["path"])
            require(not path.is_absolute(), f"{at}.path must be relative")
            if strict:
                require(sha256(directory / path) == value["sha256"], f"{at} SHA-256 mismatch for {path}")
        if kind == "Latency":
            require(value["p50_ms"] <= value["p95_ms"] <= value["p99_ms"], f"{at} percentiles out of order")
            require(value["samples"] > 0 or value["p99_ms"] == 0, f"{at} has percentiles without samples")
        return
    if kind in {"num", "numSigned", "frac"}:
        ok = type(value) in {int, float} and math.isfinite(value)
        ok = ok and (kind == "numSigned" or value >= 0) and (kind != "frac" or value <= 1)
    elif kind == "uint":
        ok = type(value) is int and value >= 0
    elif kind == "bool":
        ok = type(value) is bool
    elif kind in {"sha", "gitsha"}:
        ok = isinstance(value, str) and re.fullmatch("[0-9a-f]{%d}" % (64 if kind == "sha" else 40), value)
    elif kind == "utc":
        ok = utc(value)
    else:
        ok = isinstance(value, str) and bool(value.strip())
    require(ok, f"{at} must be {kind}")


def unique_keys(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "Duplicate JSON member")
    return result


def read(path, release, strict, include_streaming=True):
    baseline = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_keys)
    if not include_streaming:
        baseline["suites"] = [suite for suite in baseline["suites"] if suite["name"] == "core"]
    validate(baseline, "Baseline", release, path.parent, strict)
    require(baseline["schema_version"] == 1 and baseline["release"] == release, f"Incompatible {release} header")
    suites = {suite["name"]: suite for suite in baseline["suites"]}
    names = set(suites)
    require(len(suites) == len(baseline["suites"]) and names in ({"core"}, {"core", "streaming-50", "streaming-100"}),
            f"{release} requires core and either both streaming suites or neither")
    for name, suite in suites.items():
        require(len(suite["runs"]) >= 3, f"{release}/{name} needs at least 3 runs")
        indices = [run["index"] for run in suite["runs"]]
        require(indices == list(range(indices[0], indices[0] + len(indices))) and indices[0] in (0, 1),
                f"{release}/{name} run indices must be sequential")
        workload = suite["workload"]
        environment = suite["environment"]
        require(set(ROLES) <= environment["per_role_limits"].keys(), f"{release}/{name} missing role limits")
        tier = 10 if name == "core" else int(name.split("-")[-1])
        require((workload["mixed_vus"], workload["batch_vus"], workload["batch_size"]) ==
                (tier * 4 // 5, tier // 5, 50), f"{release}/{name} has incorrect mixed workload")
        if tier != 10 and release == "v2":
            streaming_roles = ("redpanda", "streaming-redis", "streaming-bridge", "streaming-worker")
            require(set(streaming_roles) <= environment["per_role_limits"].keys(), "Missing streaming role limits")
            limits = [environment["per_role_limits"][role] for role in streaming_roles]
            require(sum(limit["ram_bytes"] for limit in limits) <= 3072 * 1024**2
                    and sum(limit["cpus"] for limit in limits) <= 3, "Exceeded streaming resource limits")
        for run in suite["runs"]:
            require((run["k6_batch_slo"] is not None) == (name == "core"), f"{release}/{name} invalid k6_batch_slo")
            require(all(run["k6"][route]["samples"] > 0 for route in ROUTES)
                    and (name != "core" or run["k6_batch_slo"]["batch_ingest"]["samples"] > 0),
                    f"{release}/{name} missing latency samples")
            require(run["memory"]["sample_interval_ms"] == 1000 and run["memory"]["sample_count"] > 0
                    and set(ROLES) <= run["memory"]["peak_by_role_bytes"].keys(),
                    f"{release}/{name} missing 1s memory samples")
            memory = run["memory"]
            peaks = [memory["peak_by_role_bytes"][role] for role in ROLES]
            require(max(peaks) <= memory["peak_always_on_bytes"] <= sum(peaks), f"{release}/{name} impossible memory peaks")
            spark, duck, cdc = run["spark"], run["duckdb"], run["cdc"]
            for label, numerator, denominator, fraction in (
                    ("search", duck["zero_result_searches"], duck["total_searches"], duck["no_result_rate"]),
                    ("replay", spark["recovered_rows"], spark["eligible_replay_rows"], spark["recovery_rate"]),
                    ("DLQ", cdc["dlq_event_ids"], cdc["accepted_events"], cdc["dlq_rate"])):
                expected = numerator / denominator if denominator else (0 if label == "DLQ" else None)
                require(numerator <= denominator and
                        (fraction is expected or (fraction is not None and expected is not None
                                                 and math.isclose(fraction, expected, rel_tol=1e-12))),
                        f"{release}/{name} inconsistent {label} rate")
            require(duck["exact_parity_passed"] == (duck["exact_discrepancy_count"] == 0),
                    f"{release}/{name} inconsistent parity result")
            if strict and tier != 10:
                report = json.loads((path.parent / duck["parity"]["path"]).read_bytes())
                validate(report["streaming_input"], "Artifact", f"{release}/{name} streaming input", path.parent, True)
                raw = json.loads((path.parent / report["streaming_input"]["path"]).read_bytes())
                fields = ("trending_deltas", "trending_mae", "trending_max_abs_delta",
                          "trending_full_silver_mae", "late_beyond_watermark")
                require(raw["as_of"] == duck["as_of"] and all(report["streaming"][key] == duck[key] for key in fields),
                        f"{release}/{name} streaming evidence does not match its metrics")
    return suites


def match(base, candidate):
    require(base.keys() == candidate.keys(), "Suite sets differ")
    for name, left in base.items():
        right = candidate[name]
        require(left["workload"] == right["workload"], f"{name} workload or fixture mismatch")
        le, re = left["environment"], right["environment"]
        require({k: v for k, v in le.items() if k != "per_role_limits"} ==
                {k: v for k, v in re.items() if k != "per_role_limits"}, f"{name} environment mismatch")
        ll, rl = le["per_role_limits"], re["per_role_limits"]
        different = ll.keys() ^ rl.keys()
        optional_roles = {"redpanda", "streaming-redis", "streaming-bridge", "streaming-worker"}
        require((not different or (name.startswith("streaming-") and different == optional_roles and different <= rl.keys()))
                and all(ll[role] == rl[role] for role in ll.keys() & rl.keys()), f"{name} per-role limits mismatch")
        if name.startswith("streaming-"):
            for a, b in zip(left["runs"], right["runs"], strict=True):
                require(a["duckdb"]["as_of"] == b["duckdb"]["as_of"]
                        and [(r["product_id"], r["offline_score"]) for r in a["duckdb"]["trending_deltas"]] ==
                            [(r["product_id"], r["offline_score"]) for r in b["duckdb"]["trending_deltas"]],
                        f"{name} offline eligibility or cutoff differs")
        require([r["index"] for r in left["runs"]] == [r["index"] for r in right["runs"]], f"{name} run order mismatch")
        previous_end = None
        previous_first = None
        for a, b in zip(left["runs"], right["runs"], strict=True):
            a_time, b_time = datetime.fromisoformat(a["started_at"]), datetime.fromisoformat(b["started_at"])
            first, second = sorted((a_time, b_time))
            current_first = a_time < b_time
            require(first < second and (previous_end is None or previous_end < first)
                    and current_first != previous_first, f"{name} runs must be paired in alternating order")
            previous_end, previous_first = second, current_first


def compare(base, candidate, phase):
    rows = []

    def metric(suite, path, unit, *, higher=False, jitter=None, target=None, limit=None, inclusive=False,
               required=False, report=False):
        def collect(releases):
            values = []
            if suite in releases:
                for run in releases[suite]["runs"]:
                    key = run
                    for field in path.split("."):
                        key = key.get(field) if key is not None else None
                    values.append(key)
            return values

        old, new = collect(base), collect(candidate)
        require(not required or (new and all(v is not None for v in new)), f"Missing {suite}/{path}")
        if target is not None:
            require(old and all(v is not None for v in old), f"Missing baseline {suite}/{path}")
        a = median(old) if old and all(v is not None for v in old) else None
        b = median(new) if new and all(v is not None for v in new) else None
        a, b = [Decimal(str(v)) if v is not None else None for v in (a, b)]
        delta = (b - a) * (1 if higher else -1) if a is not None and b is not None else None
        pct = 100 * delta / a if a else None
        passed = True
        limits = []
        if limit is not None:
            limit = Decimal(str(limit))
            if higher:
                check = lambda v: v >= limit if inclusive else v > limit
            else:
                check = lambda v: v <= limit if inclusive else v < limit
            # Absolute release gates apply to every candidate run, including when the median is healthy.
            passed = bool(new) and all(v is not None and check(Decimal(str(v))) for v in new)
            operator = ("≥" if inclusive else ">") if higher else ("≤" if inclusive else "<")
            display_limit = f"{(100 * limit).normalize():f}%" if unit == "%" else f"{limit}"
            limits.append(f"{operator} {display_limit}")
        if target is not None:
            passed &= (pct is not None and pct >= target) or (a == 0 and b == 0 and limit is not None)
            limits.append(f"cải thiện ≥ {target}%")
        if jitter is not None:
            def baseline_slo_met():
                return limit is None or all(v is not None and check(Decimal(str(v))) for v in old)

            if delta is not None and delta < 0:
                passed &= baseline_slo_met() and ((pct is not None and pct >= -5) or (-delta <= jitter and jitter > 0))
            limits.append("jitter ≤ 5%" + (f" hoặc ≤ {jitter} ms" if jitter else ""))
        if not limits:
            limits.append("báo cáo" if report else "—")

        def fmt(value):
            if value is None:
                return "N/A"
            if unit == "MiB":
                value /= 1024 ** 2
            if unit == "%":
                value *= 100
            return f"{value:,.2f}"

        improvement = f"{pct:+.2f}%" if pct is not None else "N/A"
        if unit == "%" and a is not None and b is not None:
            improvement += f" ({100 * (b-a):+.2f} đpt)"
        status = "—" if report else ("PASS" if passed else "FAIL")
        rows.append((suite, path, unit, fmt(a), fmt(b), improvement, ", ".join(limits), status))
        return passed

    def core(name):
        end = []
        for route in ROUTES:
            limit = 50 if route == "single_ingest" else 15
            end.append(metric(name, f"k6.{route}.p95_ms", "ms", jitter=1 if route in ROUTES[2:] else 0,
                              limit=limit if route != "batch_ingest" else None,
                              target=15 if name == "core" and route == "batch_ingest" else None))
        for key in ("http_reqs_per_sec", "combined_events_per_sec", "batch_events_per_sec"):
            end.append(metric(name, f"k6.{key}", "req/s" if key == "http_reqs_per_sec" else "event/s",
                              higher=True, jitter=0))
        end.append(metric(name, "k6.http_req_failed_rate", "%", limit=0.01))
        end.append(metric(name, "duckdb.exact_discrepancy_count", "mục", limit=0, inclusive=True))
        for entity in ("user", "product"):
            end.append(metric(name, f"duckdb.{entity}_check_count", "mục", higher=True, limit=1, inclusive=True))
        end.append(metric(name, "cdc.cold_missing_event_ids", "mục", limit=0, inclusive=True))
        if name == "core":
            end.append(metric(name, "k6_batch_slo.http_req_failed_rate", "%", limit=0.01))
            end.append(metric(name, "k6_batch_slo.batch_events_per_sec", "event/s", higher=True, jitter=0,
                              limit=500, inclusive=True))
            end.append(metric(name, "memory.peak_by_role_bytes.ingestion-serving-api", "MiB", target=10))
            metric(name, "memory.peak_always_on_bytes", "MiB", report=True)
        invalid_runs = 0
        for run in candidate[name]["runs"]:
            profiles = [profile for profile in (run["k6"], run["k6_batch_slo"]) if profile is not None]
            accepted = sum(profile["single_accepted"] + profile["batch_accepted"] for profile in profiles)
            if run["cdc"]["accepted_events"] != accepted or run["cdc"]["hot_samples"] != accepted:
                invalid_runs += 1
        end.append(invalid_runs == 0)
        rows.append((name, "Đối soát k6/Mongo/Hot CDC", "lượt lỗi", "—", str(invalid_runs), "N/A",
                     "0 lượt lệch", "PASS" if invalid_runs == 0 else "FAIL"))
        return end

    checks = core("core")
    if phase >= 8:
        eligible = [run["spark"]["eligible_replay_rows"] for run in base["core"]["runs"]]
        candidate_eligible = [run["spark"]["eligible_replay_rows"] for run in candidate["core"]["runs"]]
        require(eligible and all(count > 0 for count in eligible) and eligible == candidate_eligible,
                "Phase 8 requires matched, nonempty labeled replay fixtures")
        for field, unit, target in (
                ("incremental_runtime_ms", "ms", 20), ("small_active_data_file_count", "tệp", 30),
                ("active_data_bytes", "MiB", 5), ("lake_file_count", "tệp", None), ("lake_total_bytes", "MiB", None)):
            checks.append(metric("core", f"spark.{field}", unit, target=target, report=target is None))
        checks.append(metric("core", "spark.recovery_rate", "%", limit=.9, higher=True, inclusive=True, required=True))
    if phase >= 9:
        require(all(run["ml"] is not None and run["ml"]["score_latency"]["samples"] > 0
                    for run in candidate["core"]["runs"]), "Missing ML latency samples")
        require(all(old["duckdb"]["total_searches"] == new["duckdb"]["total_searches"] == 26
                    and old["duckdb"]["zero_result_searches"] == 3
                    for old, new in zip(base["core"]["runs"], candidate["core"]["runs"], strict=True)),
                "Phase 9 requires the matched historical 3/26 baseline and unchanged denominator")
        checks.extend([
            metric("core", "ml.score_latency.p95_ms", "ms", limit=20, required=True),
            metric("core", "ml.score_error_rate", "%", limit=0, inclusive=True, required=True),
            metric("core", "duckdb.no_result_rate", "%", target=20, required=True),
            metric("core", "duckdb.zero_result_searches", "mục", limit=2, inclusive=True, required=True),
        ])
    if phase >= 10:
        require(all(run["chaos"] is not None and run["cdc"]["hot_samples"] == run["cdc"]["accepted_events"] > 0
                    for run in candidate["core"]["runs"]), "Phase 10 requires chaos evidence and lag for every accepted event")
        checks.extend([
            metric("core", "chaos.redis_rebuild_mttr_ms", "ms", limit=60000, inclusive=True, required=True),
            metric("core", "cdc.hot_p95_lag_ms", "ms", limit=1000),
            metric("core", "cdc.dlq_rate", "%", limit=.001),
            metric("core", "cdc.cold_missing_event_ids", "mục", limit=0, inclusive=True, required=True),
        ])
        for field in ("cold_missing_event_ids", "resume_missing_event_ids", "post_recovery_parity_discrepancies",
                      "duplicate_side_effects"):
            checks.append(metric("core", f"chaos.{field}", "mục", limit=0, inclusive=True, required=True))
    if phase == 11:
        for name in ("streaming-50", "streaming-100"):
            require(name in base, f"Missing {name} suite")
            checks.extend(core(name))
            for field in ("trending_mae", "trending_max_abs_delta"):
                checks.append(metric(name, f"duckdb.{field}", "điểm", target=100, limit=0, inclusive=True, required=True))
            checks.append(metric(name, "k6.combined_events_per_sec", "event/s", higher=True, target=10, required=True))
            metric(name, "duckdb.late_beyond_watermark", "mục", required=True, report=True)
            metric(name, "duckdb.trending_full_silver_mae", "điểm", required=True, report=True)
    return all(checks), rows


def phase9_evidence(base, candidate, base_dir, candidate_dir):
    def artifact(directory, reference):
        return json.loads((directory / reference["path"]).read_bytes())

    worst_delta, pit_errors, heldout = 0, 0, []
    for old, new in zip(base["core"]["runs"], candidate["core"]["runs"], strict=True):
        score = artifact(candidate_dir, new["ml"]["score_contract"])
        delta = score["model"]["max_probability_delta"]
        discrepancies = score["pit_exact_discrepancies"]
        require(type(delta) in (float, int) and math.isfinite(delta) and delta >= 0
                and type(score["pit_probes"]) is int and score["pit_probes"] > 0
                and type(discrepancies) is int and discrepancies >= 0, "Invalid ONNX or PIT evidence")
        worst_delta = max(delta, worst_delta)
        pit_errors += discrepancies
        left = artifact(base_dir, old["duckdb"]["summary"])["paired_search"]
        right = artifact(candidate_dir, new["duckdb"]["summary"])["paired_search"]
        for name in ("historical", "held_out"):
            events = [report[name]["events"] for report in (left, right)]
            require(events[0] and [e["keyword"] for e in events[0]] == [e["keyword"] for e in events[1]],
                    f"Phase 9 {name} search queries differ across releases")
            measurements = [(len(side), sum(e["result_count"] == 0 for e in side)) for side in events]
            if name == "historical":
                require(measurements == [(run["duckdb"]["total_searches"], run["duckdb"]["zero_result_searches"])
                                         for run in (old, new)], "Search counts do not match the original lookups")
            else:
                require(measurements[0][1] > 0, "Held-out fixture needs baseline zero-result queries")
                heldout.append(100 * (1 - measurements[1][1] / measurements[0][1]))
    checks = (worst_delta <= .0001, pit_errors == 0, median(heldout) >= 20)
    rows = [
        ("core", "ONNX max probability delta", "", "—", f"{worst_delta:.8g}", "N/A", "≤ 0.0001", "PASS" if checks[0] else "FAIL"),
        ("core", "PIT/Redis exact discrepancies", "", "—", str(pit_errors), "N/A", "0", "PASS" if checks[1] else "FAIL"),
        ("core", "Held-out search", "%", "—", "—", f"{median(heldout):+.2f}%", "≥ 20%", "PASS" if checks[2] else "FAIL"),
    ]
    return all(checks), rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--phase", type=int, choices=range(7, 12), required=True)
    parser.add_argument("--artifact-check", choices=["strict", "skip"], default="strict")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.phase == 11:
            ready, message = check_streaming(ROOT / "data/lake", args.baseline.resolve().parent,
                                             args.candidate.resolve().parent, args.out.resolve().parent)
            if not ready:
                print(message, file=sys.stderr)
                return 2
            required = {"streaming-50", "streaming-100"}
            if any(not path.is_file() or not required <= {s["name"] for s in json.loads(path.read_bytes())["suites"]}
                   for path in (args.baseline, args.candidate)):
                print("DEFERRED Phase 11 | missing matched streaming-50 and streaming-100 evidence", file=sys.stderr)
                return 2
        strict = args.artifact_check == "strict"
        base = read(args.baseline, "v1", strict, include_streaming=args.phase == 11)
        candidate = read(args.candidate, "v2", strict, include_streaming=args.phase == 11)
        match(base, candidate)
        passed, rows = compare(base, candidate, args.phase)
        if strict and args.phase >= 9:
            evidence_ok, checks = phase9_evidence(base, candidate, args.baseline.parent, args.candidate.parent)
            passed = passed and evidence_ok
            rows.extend(checks)
        header = ["Suite", "Chỉ số", "Đơn vị", "V1", "V2", "Cải thiện %", "Ngưỡng", "PASS/FAIL"]
        lines = [f"# Phase {args.phase} · {'PASS' if passed else 'FAIL'}", "",
                 f"- V1 SHA-256 `{sha256(args.baseline)}`", f"- V2 SHA-256 `{sha256(args.candidate)}`",
                 *[f"- {name} fixture SHA-256 `{suite['workload']['dataset_sha256']}`" for name, suite in base.items()],
                 "", "| " + " | ".join(header) + " |", "| " + " | ".join(["---"] * len(header)) + " |"]
        lines.extend("| " + " | ".join(row) + " |" for row in rows)
        require(args.out.resolve() not in {args.baseline.resolve(), args.candidate.resolve()}, "--out overlaps input")
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return 0 if passed else 1
    except (OSError, ValueError, OverflowError, KeyError, TypeError) as error:
        print(f"Comparison unavailable: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
