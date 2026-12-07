# v2.0.0 release acceptance — strict paired benchmark, 2026-12-07

**Verdict: READY FOR v2.0.0.** All strict Phase 7–10 SRS release gates PASS for cohort `dd7374ab0d`: ETL is 30.61% faster (gate ≥20%), small active files fall 60.00% (gate ≥30%) and active bytes fall 47.04% (gate ≥5%). All 48/48 SHA-256 artifact references, 208/208 regression tests and 61/61 separately run harness tests passed. Phase 11 remains optional and DEFERRED. The benchmark was collected from the then-uncommitted source tree; the local integration below does not claim remote CI or a new release. No waiver is used.

## Verified gate results

Collection **dd7374ab0d** contains three complete alternating V1/V2 pairs: 6,000 fixture rows, 22,832 historical rows over four days and 958 timed samples per online endpoint. **48/48 SHA-256 references** passed strict artifact verification. V1 code/JVM settings, fixture sizes, k6 workload, formulas, per-run checks, limits and gates remain unchanged; the UTC anchor was refreshed. After the user requested continuation, existing external API/harness changes were preserved as the current baseline. API, watcher, Spark and harness hashes match `frozen-sha256.json` before and after collection. This Spark task did not modify API/watcher/collector code. The warmup remained 512 requests per route plus 16 batch requests, outside timing.

| Gate | Strict exit | Verdict |
| --- | ---: | --- |
| Phase 7 | 0 | PASS |
| Phase 8 | 0 | PASS |
| Phase 9 | 0 | PASS |
| Phase 10 | 0 | PASS |
| Phase 11 | 2 | DEFERRED |

The extra **V2 ETL median ≤9.6 s stretch target is not an SRS release gate**. It remains unmet at 10.459823 s and does not block release acceptance: the unchanged NFR-8.1 gate requires ≥20% improvement against matched V1, and this cohort achieves 30.61%. No comparator formula, threshold or per-run check was changed.

Phase 11 was not opted into and lacks matched streaming-50/100 evidence. Under **NFR-11.1 and §9**, local streaming must be DEFERRED when available RAM is below **8 GiB** or free space is not **>20 GB** on each relevant filesystem. The recorded final check had **9.02 GiB available RAM**; insufficient RAM is not claimed as the reason for this cohort's DEFERRED verdict. Optional Phase 11 deferral does not block the core release.

| V2 metric | Pair 1 | Pair 2 | Pair 3 | Median |
| --- | ---: | ---: | ---: | ---: |
| Single p95, ms | 5.843 | 5.105 | 7.087 | 5.843 |
| Trending p95, ms | 2.980 | 2.174 | 3.350 | 2.980 |
| User p95, ms | 3.170 | 1.899 | 3.536 | 3.170 |
| Product p95, ms | 2.585 | 1.717 | 3.197 | 2.585 |
| Batch p95, ms | 12.889 | 13.147 | 14.552 | 13.147 |
| Batch-100, event/s | 10,897.349 | 10,746.424 | 16,533.132 | 10,897.349 |
| API peak RAM, bytes | 358,298,419.000 | 361,339,290.000 | 358,717,850.000 | 358,717,850.000 |
| V2 incremental ETL, ms | 9,939.876 | 10,537.541 | 10,459.823 | 10,459.823 |
| Small active files | 8.000 | 8.000 | 8.000 | 8.000 |
| Active bytes | 744,578.000 | 759,357.000 | 713,067.000 | 744,578.000 |
| Recovery rate | 1.000 | 1.000 | 1.000 | 1.000 |
| Hot CDC p95, ms | 618.000 | 618.000 | 620.000 | 618.000 |
| ML ONNX p95, ms | 8.504 | 8.211 | 9.266 | 8.504 |
| Search no-result rate | 0.038 | 0.038 | 0.038 | 0.038 |
| Redis MTTR, ms | 5,989.501 | 6,037.197 | 6,056.064 | 6,037.197 |
| V1 incremental ETL, ms | 14,561.967 | 15,128.170 | 15,073.244 | 15,073.244 |
| ETL improvement, % | 31.741 | 30.345 | 30.607 | 30.607 |

| Metric | V1 median | V2 median | Improvement |
| --- | ---: | ---: | ---: |
| Single p95, ms | 5.971 | 5.843 | +2.15% |
| Trending p95, ms | 3.532 | 2.980 | +15.65% |
| User p95, ms | 3.436 | 3.170 | +7.75% |
| Product p95, ms | 3.293 | 2.585 | +21.50% |
| Batch p95, ms | 157.546 | 13.147 | +91.66% |
| Batch-100, event/s | 1,009.564 | 10,897.349 | +979.41% |
| API peak RAM, bytes | 429,391,872.000 | 358,717,850.000 | +16.46% |
| V2 incremental ETL, ms | 15,073.244 | 10,459.823 | +30.61% |
| Small active files | 20.000 | 8.000 | +60.00% |
| Active bytes | 1,405,853.000 | 744,578.000 | +47.04% |
| Recovery rate | 0.000 | 1.000 | N/A |
| Hot CDC p95, ms | 1,878.000 | 618.000 | +67.09% |
| ML ONNX p95, ms | N/A | 8.504 | N/A |
| Search no-result rate | 0.115 | 0.038 | +66.67% |
| Redis MTTR, ms | N/A | 6,037.197 | N/A |

The unchanged strict comparator checks each required per-run rule; medians do not override failures. See [all comparator checks](../benchmarks/baselines/comparison.md).

## Silver/Gold execution changes

Diagnostic alternatives were kept outside the release source. Reconstructing Gold from bounded Counters passed 12 tests but slowed the three-run private median from 9,726.56 ms to 10,780.29 ms. Cache/constraint, row-reader, expression-codegen and single-action reconciliation probes did not establish a useful gain and were discarded. These profiles are not release benchmark runs; see `benchmarks/raw/silver-gold-resume-2026-12-07/diagnostic-profiles.json`.


Batches ≤50,000 raw rows temporarily disable AQE and dynamic partition pruning and use one SQL shuffle partition; finally restores all three settings. Small writes use Iceberg counts metadata. Gold keeps coalesce(1) writes and MEMORY_ONLY window caches shared by user/product aggregations; the global shared-slice experiment was discarded because it did not improve repeatable timing.

Exact bounded Counter reconciliation supplies Silver append dates and Gold counts/distinct-key checks/date sets, avoiding repeated Spark actions. Full committed-row parity is retained, including all Decimal(18,2) values, nulls and multiplicities; larger/nested data retains distributed verification. Snapshot row/file totals are used only when explicit metadata proves zero delete files; small-file counts additionally require total active bytes below the small-file threshold. Otherwise the original data/metadata scan runs. The validated Iceberg millisecond lag expression now resides directly in normalization, removing duplicate projections; Parquet behavior is unchanged. Bronze SHA verification and stored-contract hash recomputation on conflict/replay remain intact.

| Stage | Before b786773fde, median ms | Current cohort, median ms |
| --- | ---: | ---: |
| silver | 3,775.657 | 3,399.193 |
| gold | 4,533.620 | 4,680.984 |
| metrics | 260.152 | 27.661 |
| Incremental wall time | 10,898.948 | 10,459.823 |

## Run-3 API latency diagnosis and fix

Original collection `1cc7d3912d` had only 16 pre-window ingestion requests (one duplicate), not the persistent warmup burst present in the later working tree. Run-3 medians stayed near 1–5 ms while all four tails rose to 54–73 ms. During the online collection, Prometheus recorded 12,926 ms of JIT compiler CPU. Read-only cgroup sampling recorded throttling in 45/119 periods and 10,774,975 throttled microseconds across threads, versus 4,059,472–6,195,979 in the earlier runs. The API quota was two CPUs per 100 ms period. JIT competition within that quota is the supported cause of the correlated tails; these counters do not represent one continuous wall-clock pause. Original summaries omitted maxima and request timing, so exact per-request attribution cannot be reconstructed.

The previous collector already drained the initial warm CDC events and synchronously tore projects down; mixed online measurement preceded the separate batch-100 profile. There is no evidence of a prior teardown or batch-100 job overlapping that window.

The shared collector now requires zero known-event backlog in both sinks, three consecutive I/O quiet seconds, and three JVM quiet samples (≤20 ms compiler CPU and ≤0.25 CPU cores per sample). It issues 512 requests per online route plus 16 batch requests through persistent connections, outside timing; the four online routes retain 958 timed samples each. Barriers apply before warmup, mixed and the separate batch profile. Evidence includes `http-warmup.json`, `steady-state-*.json`, GC logs and p50/p95/p99/max summaries. An attempted full JSON sample exporter saturated the unchanged k6 256 MiB limit and timed out; that diagnostic attempt is preserved separately and contributed no release runs. The exporter was removed before collecting the entire measured cohort.

V2 uses G1, `MaxGCPauseMillis=10`, a 128–384 MiB heap, two compiler threads and explicit `ActiveProcessorCount=2`. Mongo's existing 8–50 connection pool and enabled Redis are pinged before startup completes; asynchronous bounded console logging retains every structured trace. No V1 source or JVM flags changed.

## Opt-in Bronze watcher

`make watch-bronze` runs `scripts/bronze_watcher.py`: poll every 60 seconds, launch Spark at 32 MiB unprocessed bytes or 30-minute oldest-file age, share a non-blocking `fcntl.flock` with manual `flock`/offline-pipeline callers, and skip an existing Compose Spark container. It never starts with `make up` or a Compose profile. Successful real runs acknowledge only unchanged prelaunch fingerprints whose SHA-256 matches the published Iceberg checkpoint; watermark races, scoped dates and arrivals during Spark remain pending. State writes are atomic and runtime-local. `--once --dry-run` uses separate simulation state and never invokes Docker. Eleven CLI tests verify thresholds, persistence, contention, failures and committed checkpoint handling. See [operations](OPERATIONS.md#opt-in-local-bronze-automation).

## Historical Spark optimization and stage profile

Short local batches use driver/executor C1 compilation, a 768 MiB driver heap, two shuffle partitions and disabled whole-stage generation. The image builds a Java 17 AppCDS archive from 16 generic synthetic events, independently of the benchmark corpus. Each measured run still launches a fresh Docker container and JVM. The archived content is Java class metadata, not precomputed fixture results. See [Java 17 CDS](https://docs.oracle.com/en/java/javase/17/vm/class-data-sharing.html).

The final image preserves all 258 audited JDK/Spark/Iceberg file hashes from the original image. AppCDS uses automatic fallback and stderr logging; a corrupt-archive fallback was verified to preserve JSON stdout and the computed result. Rebuild the image and remeasure after JDK/Spark changes. Heap, parallelism and code generation should be reassessed for sustained large workloads.

Typed private staging removes the nested JSON-string parse while preserving canonical ordering, DECIMAL(18,2), content digests and immutable Bronze SHA verification. Conflict-free Silver appends reconcile all rows added between pinned snapshots; conflict/replay retains stored-contract hydration and replay forces MERGE. Gold caches the needed windows, reuses its exact bounded Counter for dates/partitions, and retains distributed fallback, full multiplicity checks, unrelated monthly rows and daily-table compatibility. Inclusive UTC anchor tests cover 129 combinations.

The following is a diagnostic V2 before/after comparison on the same full fixture, separate from the release-pair medians above. The after column is the representative median of three cold final-image runs.

| Diagnostic V2 stage | Before ms | After ms |
| --- | ---: | ---: |
| Container/imports/other | 598.49 | 645.53 |
| JVM and SparkSession startup | 1,935.96 | 870.02 |
| Bronze SHA/contract validation | 402.56 | 367.19 |
| Silver, catalog and exact reconciliation | 6,084.45 | 3,745.59 |
| Gold recomputation and exact reconciliation | 6,856.61 | 4,314.30 |
| Active-file metadata metrics | 258.98 | 272.31 |
| generation.json publication | 14.09 | 12.70 |
| Spark shutdown | 449.30 | 252.66 |
| Total container wall time | 16,600.44 | 10,480.30 |

Catalog startup is included in the Silver total; the final representative catalog substage measured 222.44 ms. Compaction runs separately outside the unchanged incremental timer; the final-image diagnostic compaction took 5,828.36 ms.

## File layout and compaction

| V2 run | Active small files before → after | Active bytes before → after | Rewritten files |
| --- | --- | --- | ---: |
| 1 | 15 → 8 | 1,025,355 → 744,578 | 8 |
| 2 | 15 → 8 | 1,025,353 → 759,357 | 8 |
| 3 | 15 → 8 | 1,025,352 → 713,067 | 8 |

New tables group dates by month; existing daily tables remain supported and are not migrated in place. Bronze URI, byte offset and normalization contract version remain available for fail-closed hash reconstruction. Exact reconciliation runs before publication; snapshots and rollback points are retained. Active data and total retained lake storage are reported separately in the comparator.

## Regression and evidence

Full `make test`: **208/208 PASS** (49 Java, 23 CDC, 48 Spark, 12 DuckDB, 3 simulator, 12 ML and 61 harness). Separate `pytest -o cache_dir=/tmp/pytest_cache benchmarks/tests`: **61/61 PASS**. Zero failures and zero pytest cache warnings. Three existing ML dependency warnings remain. Graphify updated successfully; remote CI and Phase 11 load tests were not run.

Final pre-merge review added five regression cases and fixed two reliability issues: optional Mongo/Redis warmup failures no longer terminate startup, and CDC accumulation has a 25 ms budget (subject to one in-flight poll), runtime bound and stop checks so a steady trickle cannot wait for 250 records. Both defects were reproduced by failing tests before the fixes and independently reviewed again. The original cohort regression was 203/203; the final source passed the fresh 208/208 run above. Benchmark timings and all 48 artifacts remain from `dd7374ab0d`, collected before these two fixes; performance was not remeasured. Fresh regression, red/green and strict receipts are under `benchmarks/raw/final-merge-verified-2026-12-07/` and `benchmarks/raw/final-merge-2026-12-07/`.

| File | SHA-256 |
| --- | --- |
| v1.json | 912672269c6f35730a4c6ae45e587a6a9229cbb33ed151bfaf56900c208070ab |
| v2.json | 69e9a7cabec097de992184f303650cf56846207a58dde89fbbb70185431d6b62 |
| comparison.md | c2992dff6004a0bbc4d5feab8412f1b852c703b0e75a246078f478283aa02703 |

Raw collection: `benchmarks/raw/dd7374ab0d/`. Regression, frozen source catalog, host pressure and strict receipts: `benchmarks/raw/silver-gold-resume-2026-12-07/`. Earlier complete and aborted cohorts remain separate; no runs were combined. Historical optimization/review evidence is under `benchmarks/raw/silver-gold-2026-12-07/` and `benchmarks/raw/run3-fix-2026-12-07/`.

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

NFR disposition: All required strict Phase 7–10 core release gates PASS; the release is READY FOR v2.0.0 under the SRS. The ≤9.6 s ETL stretch target remains unmet and is reported separately from acceptance. Phase 11 remains optional and DEFERRED; no streaming performance or remote CI claim is made.

## Resource safety and publication

Heavy tests and benchmark jobs ran sequentially, with no Bronze watcher observed. The root filesystem stayed above 4.5 GB free. The current cohort cleans its isolated temporary projects/volumes; pre-existing resources are preserved. Automated approval rejected cleanup of the older phase10-677937eacb85 project because ownership/completion was not proven, so it was left untouched. No docker prune or Docker-root edit was performed. Subsequent integration is local only; no new tag or push is part of this work. Phase 11 remains DEFERRED because matched streaming-50/100 evidence is absent. Available RAM at the final check was 9.02 GiB; no Phase 11 load run was requested or performed. No new release was published by this work; the existing GitHub v2.0.0 tag remains at `1558077`.
