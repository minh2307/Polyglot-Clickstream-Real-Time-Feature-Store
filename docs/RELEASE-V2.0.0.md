# v2.0.0 release acceptance — final paired benchmark, 2026-12-05

**Verdict: BLOCKED.** The final measured evidence exists and is SHA-256 verified; four core quantitative targets fail. No threshold, fixture result or missing event was relabeled to make the gate pass. Phase 11 optional DEFERRED is not the reason for the core failure.

The complete [SRS V2](SRS-V2.md) contains sections 1–10, phases 7–11 and no custom Phase 12. Sections 1/3/9/10 require matched measurements and all core phases 7–10 to PASS before tagging/merging. This run compares frozen V1 `ea5d07016db8b8d7a95a95459e9322d29066093c` with current V2 working-tree runtime at HEAD `a0c45331abdada4268b8d12cdaaf23fcc6d92ba7`. The only code edits for this run fix evidence-path construction in the benchmark collector and add a regression test; core application behavior is unchanged. No commit/tag/push was run.

## Final gate results

| Gate | Comparator exit | Result and evidence |
| --- | ---: | --- |
| Phase 7 | 0 | PASS: batch p95 improvement 90.17%, API peak RAM improvement 19.56%, serving medians 4.56–6.49 ms, every candidate run meets serving SLOs. |
| Phase 8 | 1 | FAIL: ETL +54.11%, small files +25%, active bytes +127.96%; required reductions are ≥20%, ≥30%, ≥5%. Eligible replay 10/10 per run passes. |
| Phase 9 | 1 | Cumulative FAIL inherited from Phase 8. All new ML/PIT/search checks PASS: score median p95 7.19 ms, errors 0, model delta 2.0750248e-8, PIT/Redis discrepancies 0, historical search improvement 66.67%, held-out 60%. |
| Phase 10 | 1 | Cumulative FAIL. Additional failure: V2 hot CDC p95 2,720 / 3,081 / 3,402 ms, each above <1,000 ms. Chaos MTTR and all integrity checks PASS. |
| Phase 11 optional | 2 | DEFERRED: available RAM 7,344,582,656 bytes at comparator invocation (<8,589,934,592); disk now passes. Neither streaming-50 nor streaming-100 performance was collected. |
| Functional regression | 0 | 151/151 cases passed locally, no skips; isolated chaos PASS. Following collector-only fix, 31 harness tests PASS. |

[CI #14](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/actions/runs/47379233467/job/145202517891) passed 151 tests and the full Phase 11 integration smoke. This verifies CI smoke, not the optional 50/100 VU performance targets. The prior local regression log is `benchmarks/raw/release-validation/regression-2026-12-05.log`, SHA-256 `1a4b8ff008d3f3f50f1ecfee549531151774672db2b5442640f3e5599cac6e6a`. Test inventory: Java 41, CDC 16, Spark 25, DuckDB/snapshots 12, simulator 3, ML 12, harness 30 and streaming unit/real-Redis 12. The new path regression test increases the current harness count to 31; the entire 152-case suite was not rerun because only the collector changed.

## Final verified comparison

| Metric / workload | V1 | V2 current working tree | Change V2 vs V1 |
| --- | ---: | ---: | ---: |
| Single ingest p95 | 42.53 ms | 27.06 ms | -36.38% |
| Batch ingest p95, mixed batch 50 | 521.09 ms | 51.20 ms | -90.17% |
| Trending p95 | 12.94 ms | 6.49 ms | -49.87% |
| User features p95 | 15.23 ms | 6.15 ms | -59.61% |
| Product features p95 | 11.18 ms | 4.56 ms | -59.21% |
| HTTP throughput | 344.00 req/s | 346.50 req/s | +0.73% |
| Combined accepted ingestion | 336.83 events/s | 339.28 events/s | +0.73% |
| Batch accepted ingestion, mixed | 252.09 events/s | 253.92 events/s | +0.73% |
| Batch accepted ingestion, dedicated batch 100 | 1,084.75 events/s | 13,562.72 events/s | +1150.30% |
| API sampled peak RAM | 404.40 MiB | 325.30 MiB | -19.56% |
| Same-sample always-on peak RAM | 628.54 MiB | 514.78 MiB | -18.10% |
| ETL incremental runtime | 13,031.39 ms | 20,082.98 ms | +54.11% |
| Small active data files | 4.00 files | 5.00 files | +25.00% |
| Active data bytes | 277,634.00 bytes | 632,883.00 bytes | +127.96% |
| Total lake files | 14.00 files | 104.00 files | +642.86% |
| Total lake bytes | 3,238,124.00 bytes | 3,992,753.00 bytes | +23.30% |
| Hot CDC p95 lag outside faults | 1,607.00 ms | 3,081.00 ms | +91.72% |
| ML score p95 | N/A ms | 7.19 ms | N/A |
| Redis rebuild MTTR | N/A ms | 5,522.37 ms | N/A |
| User/product exact discrepancies | 0.00 items | 0.00 items | N/A |
| Eligible DLQ recovery | 0% | 100% | +100 pp |
| Historical search no-result rate | 3/26 (11.54%) | 1/26 (3.85%) | −66.67% (−7.69 pp) |
| Held-out search no-result rate | 5/8 (62.50%) | 2/8 (25.00%) | −60.00% (−37.50 pp) |
| LightGBM–ONNX max probability delta | N/A | 2.0750248e-8 | N/A |

Change is `(V2 − V1) / V1`. For full units, thresholds, improvement signs and every individual acceptance check, use the [generated strict comparator report](../benchmarks/baselines/comparison.md). Recovery and zero baselines use percentage points or N/A; no relative MTTR/model gain is claimed without a V1 measurement.

## Collection and artifact provenance

Collection ID `37047f54b7`; fixture 6,000 rows, seed 4207, dirty rate 4%, late rate 10%, duplicate ratio 5%, 10 users. Core mixed uses 8+2 VUs and batch 50; dedicated batch SLO uses batch 100. Three pairs ran sequentially in alternating order using identical source requests, warmup and limits. No production containers/volumes were used. `source_snapshot` archives V1 from its frozen tag and copies V2 from the actual working tree; source/JAR/plan/harness hashes and `git_dirty` are retained in each `cdc.json` runtime block. Baseline HEAD does not by itself describe uncommitted code: collector patches and hashes are retained below.

The model was prepared in `benchmarks/raw/release-final-2026-12-05/model-input/artifacts-clean/`: actual Spark Iceberg snapshot `2265451874165408345`, DuckDB PIT dataset, time split/observed label filtering, 20 training and 8 evaluation rows. It is a deterministic synthetic test model and has no production quality claim. Training data/model hashes and manifest are retained; the earlier rejected fixture is separate and was not used for this collection.

| File / input | SHA-256 |
| --- | --- |
| `benchmarks/baselines/v1.json` | `79880b4ac4e8d123229d1aa6f4e722f146e2af33d194067d6ca5014d8cea1a58` |
| `benchmarks/baselines/v2.json` | `7dad8d4b03b9f7c3724b324ae6e612ee613c5f72d5843d23a3251737ed625c93` |
| `benchmarks/baselines/comparison.md` | `d4b03b0f8a51b93665673858a2354080065ea520ed51dbd6547cfdc1e27a4ef7` |
| Fixture JSONL | `7575cce33c6a19f713a8e76aef02a1f165280089533d7a111ec4e14de12ba686` |

All **48 artifact references** exist and match their declared SHA-256. Files are ignored under `benchmarks/raw/37047f54b7/`; `artifact-verification.json`, collection logs, previous-baseline backups, exit-code receipts and collector patches are under `benchmarks/raw/release-final-2026-12-05/`. A fresh clone must restore raw evidence before strict validation; `--artifact-check skip` alone cannot verify raw contents. The raw JSON/Markdown files were not fabricated or edited to change measured results. The final `comparison.md` is emitted by the comparator.

```bash
bash benchmarks/collect_baseline.sh --release paired --suite core --phase 10 --runs 3 \
  --fixture benchmarks/raw/release-final-2026-12-05/fixture \
  --model-dir benchmarks/raw/release-final-2026-12-05/model-input/artifacts-clean/model \
  --out benchmarks/baselines
# collection exit 0: publishes complete baselines; it is not the acceptance verdict.
python3 benchmarks/compare_releases.py --phase 10 --artifact-check strict \
  --baseline benchmarks/baselines/v1.json --candidate benchmarks/baselines/v2.json \
  --out benchmarks/baselines/comparison.md
# exit 1: measured gate FAIL, not unavailable evidence.
```

The original collector failed before creating the first test stack because a conditional path expression returned a string instead of a Path. The paired comparison path had the same precedence mistake. Both path sites were corrected without changing timing, workloads, thresholds or engines; a new test exercises matched/mismatched Bronze and cutover files for core and streaming directory layouts. The failed attempt is retained under `benchmarks/raw/95603a67d8/`; original baseline backups remain under the release raw directory. The subsequent complete collection is the sole source for the refreshed baselines.

## Chaos results

Earlier isolated local test: MTTR **6.01 s**, 15 accepted events and zero missing/resume/parity/duplicate errors; report `benchmarks/raw/phase10-ci.yxdgDS/chaos.json`, SHA-256 `ea3ee47fc943b114d21f0119fbcc6e953004c17528733d4a8df9e29f31ec227c`.

Final measured three-run MTTRs: 5,522.366596 / 5,503.619248 / 5,933.952904 ms, median **5.52 s**. Every run has zero missing IDs, resume loss, post-recovery parity errors and duplicate side effects. Chaos baseline lag is separate from the mixed/SLO workload lag: the latter fails Phase 10 and cannot be replaced by the smaller chaos sample.

## Requirement-by-requirement implementation audit

Paths below are repository-relative. “Covered” means implementation and corresponding tests were located and the matching runtime passed CI; it does not waive the gate results above or prove every SRS scenario was separately measured.

| SRS ID | Code / configuration located | Verification coverage and limit |
| --- | --- | --- |
| FR-7.1 | `tools/simulator/src/simulator/cli.py`, `benchmarks/collect_core.py`, `benchmarks/compare_releases.py` | Deterministic export, SHA, fixed workload/limits, paired run order, schema, percentage and zero-baseline tests in simulator/harness. |
| FR-7.2 | API `exception/GlobalExceptionHandler.java` | `ApiErrorMvcTest`: unknown route, invalid arguments, method handling, safe generic errors. |
| FR-7.3 | API `application.yml`, `service/CartAbandonWorker.java` | Virtual threads enabled; `Phase7RuntimeIntegrationTest`, `Phase3RedisServingIntegrationTest`; runtime/source hashes, GC configuration and per-run logs captured. |
| FR-7.4 | API `service/EventIngestionService.java` | `BulkMode.UNORDERED`, index mapping, duplicate and retry behavior; batch unit and replica-set integration tests. |
| FR-7.5 | API `filter/IngestRateLimitFilter.java`, `resources/lua/` | Atomic Lua token bucket, Redis failures, disabled mode; `IngestRateLimitIntegrationTest`. |
| FR-7.6 | API Actuator/Micrometer config; monitoring scrape config | Prometheus route and samples tested; CI validates monitoring configuration. |
| FR-8.1 | Spark `Dockerfile`, `src/etl/iceberg*`, DuckDB `Dockerfile` | Iceberg 1.10.0 JAR SHA pinned; Spark 3.5.3; DuckDB 1.4.3 extensions pinned; offline snapshot tests. |
| FR-8.2 | Spark Iceberg pipeline and committed Bronze archive index | SHA/contiguity/null failure checks, late event merge, cross-day and dedup audit tests. |
| FR-8.3 | Spark generation publication and Gold recomputation | Crash/retry tests, revenue/cycle invariants, Parquet rollback mode. |
| FR-8.4 | Spark compaction, DuckDB snapshot reads | `test_late_merge_compaction_and_cross_engine_oracle`; published snapshots retained. Performance fixture lacks a partition eligible for compaction. |
| FR-8.5 | `pipelines/spark-etl/contracts/1.0.json`, contract validation | Parametrized money, type, timestamp, legacy/null/duplicate checks and fail-closed publication tests. |
| FR-8.6 | Spark CLI `dlq-replay`, replay ledger | Preview default, deterministic repair allowlist, twice-run replay and crash recovery tests. |
| FR-9.1 | `analytics/duckdb/src/analytics/pit_dataset.py` | `ASOF LEFT JOIN`, pinned snapshot and anchors/output manifest; PIT boundary tests. |
| FR-9.2 | `analytics/duckdb/tests/test_pit_dataset.py`, harness phase9 probes | Independent range oracle and future injection tests; final paired PIT/Redis measurement has zero discrepancies. |
| FR-9.3 | `services/ml-inference/src/ml_inference/train.py`, `model.py`, `Dockerfile` | Time split/label availability, ONNX delta, model digest and feature-order checks; runtime image excludes LightGBM. |
| FR-9.4 | ML `app.py`, concurrent feature requests | Shared cutoff, API key, finite risk, dependency timeout/HTTP failure ->503, trace tests. Final score p95 and error-rate artifacts pass. |
| FR-9.5 | ML `search.py`, `benchmarks/phase9.py`, search fixture | NFKC, single-hop mapping, immutable versions/pointer rollback and real catalog result-count tests. |
| FR-10.1 | `infra/monitoring/`, CDC `metrics.py` | Prometheus/Grafana opt-in, provisioned dashboards/alerts and verified DQ denominator; CI promtool and dashboard tests. |
| FR-10.2 | API `filter/TraceFilter.java`, Mongo validator, CDC trace helpers | Compatible optional trace metadata; API/CDC tests and chaos end-to-end probe. |
| FR-10.3 | `benchmarks/chaos.py`, `scripts/chaos_verify.sh` | Isolation checks before Redis fault, durable cutoff rebuild, readiness 503 and parity; CI executes fixture. |
| FR-10.4 | Same chaos harness and independent CDC checkpoints | Worker stop/resume under load, token/cluster continuity, accepted-event reconciliation and duplicate side effects checked in CI. |
| FR-10.5 | `.github/workflows/ci.yml`, regression script | Push/PR triggers, build/cache, schema/Compose validation, regression, isolated chaos and streaming smoke. No release provenance artifact publication configured. |
| FR-11.1 | `services/streaming-v2/{bridge,broker,worker}.py`, Avro schemas | Ack-before-checkpoint, crash tests, backward schema compatibility; internal endpoints; distinct Redis namespace and durable AOF before offset commits. |
| FR-11.2 | Worker and Lua projection, Redis projection tests | Inclusive 3600s window, weights, dedup, min watermark/idleness, late lane; smoke/integration PASS. 50/100 VU load evidence unavailable. |
| FR-11.3 | API exact trending controller/service and Lua query | Default approximate behavior, exact cutoff/503/tie-break/window tests; smoke PASS. |

NFR disposition: NFR-7.1/7.2 pass in the final paired measurement. NFR-8.1 fails; NFR-8.2 passes with 10/10 eligible recoveries in each final V2 run. NFR-9.1/9.2 pass with measured HTTP score/model/PIT/search evidence. NFR-10.1 fails hot CDC lag while loss/DLQ checks pass; NFR-10.2 passes all three chaos runs. NFR-11.1 defers correctly for RAM; NFR-11.2 remains unmeasured. No threshold was relaxed.


## Hygiene, resource safety and validation

`.gitignore` already excludes `.v2_runner/`, `.codex/`, `.agents/`, `benchmarks/raw/`, `benchmarks/evidence/`, `data/lake/` and `.env`. Three preexisting tracked `.codex` safety/test files remain tracked; ignore rules do not untrack files. No new secret, model binary, JAR or raw evidence is staged. Local outputs/model bundles are gitignored. The intentionally tracked baseline JSON and generated comparison are the only benchmark evidence prepared for review.

Root disk is now **42G free**, well above 4608 MiB and the optional streaming disk threshold. All temporary collection/chaos containers, named test volumes and source copies were cleaned by the harness. Existing operational services were left alone. No Docker prune, daemon/storage/security changes, commit/tag/push or system service changes were made.

Validation: strict artifact checks for phases 7–10, Phase 11 exit 2 / DEFERRED, JSON validation, unit tests including collector regression, Markdown local links/anchors, Bash syntax, py_compile, all-profile and observability/streaming Compose config, and disk checks. Core failure is quantitative, not lack of disk or missing ML/chaos artifacts.

## Remaining acceptance work

1. Fix Phase 8 performance or supply a representative predeclared workload that meets its fragmentation applicability while keeping matched inputs/limits. Current 6,000-row run fails all three required improvements; do not waive the thresholds or relabel it PASS.
2. Reduce hot CDC lag under the matched core workload below 1,000 ms on every V2 run; current values are 2,720–3,402 ms with no lost accepted events.
3. After those implementation changes, rerun regression and the full paired benchmark at the intended release state. Core phases 7–10 must all return 0 before `READY FOR v2.0.0`.
4. Keep optional Phase 11 DEFERRED while RAM is below 8 GiB. Its defer is independent of core acceptance. If opted in later, collect both 50/100 VU tiers and validate exact-policy drift and throughput.
