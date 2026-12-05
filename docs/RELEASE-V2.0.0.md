# v2.0.0 release acceptance — optimized paired benchmark, 2026-12-05

**Verdict: READY FOR v2.0.0 with approved waiver `WAIVER-V2.0.0-ETL-01`.** The release owner approved the incremental ETL runtime exception on 2026-12-05 for collection `040e7b9817`. Incremental ETL remains 14.28% slower than frozen V1 and is the only failing comparator metric. The [waiver](waivers/WAIVER-V2.0.0-ETL-01.md) changes release acceptance only; raw measurements, thresholds and strict comparator exit codes remain unchanged. This is not a claim that the current uncommitted tree has passed remote CI.

The [SRS V2](SRS-V2.md) has sections 1–10 and no custom Phase 12. Thresholds, frozen V1 code, Decimal precision and integrity checks were not relaxed. Commit and push were explicitly authorized after waiver approval; release tagging was not requested.

## Final gate results

Collection `040e7b9817` measured three alternating V1/V2 pairs. Both releases used the same 6,000-row core fixture and 22,832 archived events across four historical days. Historical rows were declared by SHA-256 in the plan before collection. Strict verification checked all 48 artifact references. V1 was frozen at tag `v1.0.0`. V2 was measured from the working tree at `b0c2230746382de8dc2e0699a4b56cd856b6ab32`.

| Gate | Strict comparator exit | Measured result | Release disposition |
| --- | ---: | --- | --- |
| Phase 7 | 0 | PASS | ACCEPTED |
| Phase 8 | 1 | FAIL: ETL runtime only | ACCEPTED WITH WAIVER |
| Phase 9 | 1 | FAIL: inherited ETL runtime only | ACCEPTED WITH WAIVER |
| Phase 10 | 1 | FAIL: inherited ETL runtime only | ACCEPTED WITH WAIVER |
| Phase 11 | 2 | DEFERRED: local RAM <8 GiB | OPTIONAL / DEFERRED |

| Metric | Unit | V1 | V2 | Improvement | Gate |
| --- | --- | ---: | ---: | ---: | --- |
| Incremental ETL runtime | ms | 14,553.97 | 16,632.07 | -14.28% | WAIVED (strict FAIL) |
| Small active data files | tệp | 20.00 | 9.00 | +55.00% | PASS |
| Active data size | MiB | 1.34 | 0.79 | +40.96% | PASS |
| Hot CDC p95 | ms | 1,657.00 | 621.00 | +62.52% | PASS |
| Batch ingest p95 | ms | 556.42 | 17.68 | +96.82% | PASS |
| API peak RAM | MiB | 398.70 | 313.60 | +21.34% | PASS |
| Batch 100 throughput | event/s | 1,036.69 | 14,535.40 | +1302.10% | PASS |
| Redis rebuild MTTR | ms | N/A | 6,048.40 | N/A | PASS |

Pre-push validation verified **180 distinct tests**: 45 Java, 20 CDC, 32 Spark, 12 DuckDB, 3 simulator, 12 ML, 44 harness and 12 streaming tests. The initial full invocation reached Phase 11 but its host Python lacked dependencies; those 12 tests then passed using the prepared Python environment and temporary real Redis. The new offline label-cutoff check passed in the 44-test harness rerun. Isolated chaos passed. Optional local Phase 11 broker and performance runs remained DEFERRED because available RAM was below 8 GiB. Pre-push output and check receipts are in `benchmarks/raw/iceberg-layout-2026-12-05/`; the earlier complete 178-test run remains in `regression-resumed.log`. The [strict comparator](../benchmarks/baselines/comparison.md) shows each gate and its original threshold.

## Iceberg layout and compaction

New tables group event and feature dates by month, while the new writer still supports existing daily tables. Existing tables are not migrated in place. Gold partition replacement preserves rows outside the affected key scope. Silver keeps the Bronze URI, record offset and contract version, and derives per-record hashes from the SHA-verified archive when resolving conflicts or replay. Bronze archives and their contracts must be retained for the lifetime of the snapshots that reference them. Use the Parquet rollback path for clients tied to the previous Silver layout. Reconciliation checks exact values and multiplicity before publication and uses Spark for larger inputs.

| V2 run | Small active files before → after | Active bytes before → after | Files rewritten |
| --- | --- | --- | ---: |
| 1 | 15 → 9 | 1,040,053 → 831,650 | 7 |
| 2 | 15 → 9 | 1,040,046 → 830,112 | 7 |
| 3 | 15 → 9 | 1,040,053 → 829,303 | 7 |

The earlier one-day collection `9db5fb86f8` remains under `benchmarks/raw/9db5fb86f8/`. Its baseline JSON, comparator report and hashes are backed up under `benchmarks/raw/iceberg-layout-2026-12-05/` as `one-day-*`. Each collection compares V1 and V2 on its own matched fixture.

## Evidence

| File | SHA-256 |
| --- | --- |
| `v1.json` | `0bcbd035648f14b9e99399ef7f7d1da28d93e691f3befd4d70a559d9cda7afbe` |
| `v2.json` | `48def9ddaef8a3b285b6b5d507a91d4a6300f622b2b0a291e6a3e02f45689170` |
| `comparison.md` | `a07269cfe97983ba0e9153e867e8683238ba0148712b64db88aff21f6efb526c` |
| `regression-resumed.log` | `f2f8fcc85d622163e6cffc0a270611001c4271cfcbe639c45cdb88d2fe73dbf1` |

Raw artifacts and the workload plan are under `benchmarks/raw/040e7b9817/`. The source patch, comparator receipts and regression log are in `benchmarks/raw/iceberg-layout-2026-12-05/`.

The release pair can be collected with `bash benchmarks/collect_baseline.sh --release paired --suite core --phase 10 --runs 3` plus a fresh fixture, the verified model bundle and an output directory. The collector validates each artifact before saving the pair. The strict comparator uses the published raw artifacts.

## Chaos results

Hot CDC p95 measured 621 / 625 / 617 ms in the three V2 runs. Paired Redis rebuild MTTR measured 6.05 / 6.08 / 5.69 s. Integrity results are in the generated Phase 10 comparator. The earlier standalone 6.01 s chaos run remains historical.

## Requirement-by-requirement implementation audit

Paths below are repository-relative. “Covered” means implementation and corresponding tests were located and the current runtime passed local regression; it does not waive the gate results above or prove every SRS scenario was separately measured.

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
| FR-8.4 | Spark compaction, DuckDB snapshot reads | `test_late_merge_compaction_and_cross_engine_oracle`; published snapshots retained. Four immutable warmup micro-batches create an eligible partition; eligible partitions rewritten with snapshot and row reconciliation. |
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

NFR disposition: NFR-7.1/7.2 pass in the final paired measurement. NFR-8.1 runtime fails quantitatively and is WAIVED only for this v2.0.0 fixture/collection; its file and byte gates pass. NFR-8.2 passes with 10/10 eligible recoveries in each final V2 run. NFR-9.1/9.2 pass with measured HTTP score/model/PIT/search evidence. NFR-10.1 passes hot CDC lag and loss/DLQ checks; NFR-10.2 passes all three chaos runs. NFR-11.1 defers correctly for local RAM; NFR-11.2 performance remains unmeasured. No threshold was relaxed.



## Hygiene, resource safety and validation

`.gitignore` excludes `.v2_runner/`, `.codex/`, `.agents/`, `benchmarks/raw/`, `benchmarks/evidence/`, `data/lake/` and `.env`. No new secret/model/JAR/raw evidence is staged. Runtime patches, tests, baseline JSON/report and documentation are the reviewable changes.

Root disk remained above the 4608 MiB guardrail and finished with 41G free. The harness cleaned its temporary containers, named volumes and source copies. Existing services were left alone.

Validation: full local regression and collector-only retest, isolated chaos, strict artifact checks and schema validation, Phase 11 exit 2, Bash/Python syntax, Markdown paths/anchors, all-profile Compose configuration and disk/resource checks. Quantitative Phase 8 runtime failure remains explicit under the approved waiver.

## GitHub Actions verification

Checked on 2026-12-05: [Regression CI #18](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/actions/runs/47513927088) completed successfully at `3f778316d3881ec27e9c6b5f33aa2ce4e6c08b5b` (pull request event). All five jobs passed: Harness and configuration, Regression / online, Regression / lake, Regression / ml, and Compose and regression suites. The corresponding [push run #17](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/actions/runs/47510127082) also passed.

The online job log confirms 12 Phase 11 unit/schema tests and `Phase 11 integration smoke PASS`; the CI runner passed disk/RAM preflight and actually ran the broker smoke. This is distinct from the locally DEFERRED Phase 11 performance benchmark and does not prove NFR-11.2 load targets. Local HEAD `b0c2230` uses `[skip ci]` and has no push run. Neither successful run covers the uncommitted Iceberg/CDC changes, new baseline files or this waiver documentation.

## Follow-up and publication

The approved waiver removes the measured ETL acceptance blocker for v2.0.0 only. The commit containing the reviewed working tree must pass CI before publication. Commit and push were authorized on 2026-12-05; no release tag is part of that authorization. Keep the original strict FAIL and evidence hashes when preparing release notes.

For v2.1.0, measure cold-start and stage costs separately, evaluate C1-only JIT for short-lived Spark jobs, and benchmark the existing conflict-free append path at larger volumes. Preserve the verified file/byte gains, exact money values, snapshot reconciliation and replay. Production amortization and the proposed JVM speedup remain hypotheses until measured.
