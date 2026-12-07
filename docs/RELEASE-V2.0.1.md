# v2.0.1 — Release notes

Runtime source: [`7e540d0`](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/commit/7e540d03b04fcb3a6af05315c557d833c10f2743) on `main`. The release commits add these notes and a smoke-test readiness retry guard to the unchanged production runtime; the exact release/tag commit and its post-notes CI run are recorded in the GitHub Release. This follow-up adds small-batch lakehouse optimizations, opt-in Bronze watching and ingestion reliability fixes while retaining the public API and data contracts.

## Changes since v2.0.0

- **Spark / Iceberg:** batches of ≤50,000 raw rows temporarily disable AQE and dynamic partition pruning and use one shuffle partition, restoring settings afterward. Counts metadata, safe snapshot totals and reuse of verified Counters remove repeated actions. Gold retains shared window caches and coalesced writes; typed staging preserves exact `DECIMAL(18,2)`, immutable Bronze SHA-256 verification, stored-contract replay and full parity checks. The runtime image builds AppCDS from generic synthetic events, independently of the benchmark corpus.
- **API:** bounded connection warmup, Mongo connection pooling and asynchronous structured logging reduce cold-path overhead. Warmup failures are best-effort per backend: unavailable Redis no longer terminates API startup through the warmup runner. Health checks and request error handling remain authoritative.
- **CDC:** a 25 ms accumulation budget, runtime deadline and stop checks prevent a steady stream from waiting for all 250 records before delivery. The budget is subject to one in-flight cursor poll; it is not an end-to-end latency guarantee. Existing Redis Lua deduplication and checkpoint ordering remain intact.
- **Bronze watcher:** explicit `make watch-bronze` opt-in, polling every 60 seconds and triggering at 32 MiB unprocessed input or 30-minute oldest-file age. A shared non-blocking lock prevents overlapping Spark runs. Successful runs acknowledge only unchanged files whose SHA-256 matches the published checkpoint. It runs in the foreground, starts no scheduler and never launches with `make up`.
- **Validation and docs:** five regression cases cover warmup outages and CDC trickle/stop/missing-document handling. An additional smoke regression covers a startup TCP reset: readiness now retries `ConnectionError` within the existing 60-second deadline, without changing HTTP/parity assertions or release gates. Benchmark warmup uses persistent connections and steady-state barriers outside timing. The README now presents architecture, measured results, quickstart and documentation links concisely.

## Verification

- **Runtime CI: PASS** — [Regression CI #21](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/actions/runs/47841164729), **5/5 jobs successful and 220/220 tests passed** on runtime commit `7e540d0` (push to `main`, attempt 1).
- **Release-commit gate:** the notes commit must pass its own CI before tagging; the final commit and CI link are recorded with the published GitHub Release.
- **CI integration smoke:** Phase 11 integration smoke PASS; this does not establish the separate 50/100-VU performance targets.
- **Local regression:** 208/208 tests passed: 49 Java, 23 CDC, 48 Spark, 12 DuckDB, 3 simulator, 12 ML and 61 benchmark harness tests. The separately requested pytest harness and post-merge harness each passed 61/61; no pytest cache warnings were recorded. After the smoke-readiness guard was added, the complete harness passed 62/62 locally; the production runtime was unchanged.
- **Local benchmark evidence:** all strict Phase 7–10 comparator gates PASS for cohort `dd7374ab0d`; 48/48 artifact references passed SHA-256 verification. These are local benchmark results, separate from CI regression and smoke checks.

Runtime CI #21 test breakdown (before the additional smoke-readiness regression):

| CI suite | Tests passed |
| --- | ---: |
| Java API | 49 |
| CDC | 23 |
| Spark ETL | 48 |
| DuckDB / snapshot parity | 12 |
| Simulator | 3 |
| ML inference / training / search | 12 |
| Benchmark harness / configuration | 61 |
| Streaming unit / schema / Redis | 12 |
| **Total** | **220** |

## Verified paired benchmark snapshot

Cohort **`dd7374ab0d`** contains three complete alternating V1/V2 pairs on the same 6,000-row core fixture, 22,832 historical rows over four days and 958 timed samples per online endpoint. V1 code, fixture sizes, comparator formulas, per-run rules and release thresholds were preserved. The cohort measured the then-uncommitted optimization tree; the retained `v2.json` commit SHA `1558077` identifies its base commit, not the exact measured runtime.

| Metric | V1 median | V2 median |
| --- | ---: | ---: |
| Incremental ETL | 15.073 s | 10.460 s |
| Small active data files | 20 files | 8 files |
| Active data bytes | 1,405,853 B | 744,578 B |
| Hot CDC p95 | 1,878 ms | 618 ms |
| Single ingest p95 | 5.97 ms | 5.84 ms |
| Trending p95 | 3.53 ms | 2.98 ms |
| User features p95 | 3.44 ms | 3.17 ms |
| Product features p95 | 3.29 ms | 2.59 ms |
| Batch ingest p95 | 157.546 ms | 13.147 ms |
| Batch-100 throughput | 1,009.56 event/s | 10,897.35 event/s |
| API peak RAM | 409.50 MiB | 342.10 MiB |
| ONNX score p95 | N/A | 8.50 ms |
| Redis rebuild MTTR | N/A | 6.04 s |

Incremental ETL is **30.61% faster** (gate ≥20%), small active files are **60.00% fewer** (gate ≥30%) and active data bytes are **47.04% lower** (gate ≥5%). Recovery is **100%** on the eligible fixture and parity discrepancies are zero. No ETL waiver is used for this recorded cohort.

The API figures are endpoint p95 medians; they do not describe end-to-end CDC latency. Active-byte savings exclude retained snapshots and catalog metadata: total lake size grew from 15.20 MiB to 16.98 MiB (+11.70%) on this fixture.

## Scope and remaining limits

- The extra **≤9.6 s incremental ETL stretch target remains unmet** at 10.460 s. It is not an SRS release gate and was not waived or used to change any comparator threshold.
- **Benchmark timings predate the final warmup and CDC reliability fixes.** Those fixes passed fresh regression on the target source, but performance was not remeasured afterward. CI regression does not substitute for a fresh benchmark.
- **Phase 11 load performance remains DEFERRED:** matched streaming-50/100-VU evidence is unavailable. Optional streaming unit/integration smoke checks, when run in CI, do not establish those load targets. Per NFR-11.1 / §9, local streaming requires ≥8 GiB available RAM and >20 GB free on each relevant filesystem; insufficient resources must defer execution.
- New Iceberg tables use monthly partitions; existing daily-partition tables remain supported without automatic migration. Keep immutable Bronze and referenced contract versions for snapshot provenance. Keep ≥4,608 MiB free and run heavy local batch jobs sequentially.

## Provenance and operations

- [Full local acceptance audit](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/blob/7e540d03b04fcb3a6af05315c557d833c10f2743/docs/RELEASE-V2.0.0.md), [strict comparator report](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/blob/7e540d03b04fcb3a6af05315c557d833c10f2743/benchmarks/baselines/comparison.md), [V1 baseline](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/blob/7e540d03b04fcb3a6af05315c557d833c10f2743/benchmarks/baselines/v1.json) and [V2 baseline](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/blob/7e540d03b04fcb3a6af05315c557d833c10f2743/benchmarks/baselines/v2.json).
- [Operations](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/blob/7e540d03b04fcb3a6af05315c557d833c10f2743/docs/OPERATIONS.md) and [SRS release/resource gates](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/blob/7e540d03b04fcb3a6af05315c557d833c10f2743/docs/SRS-V2.md).
- Raw benchmark and local test receipts remain in ignored local evidence directories; they are not attached as public release assets.
- The existing `v2.0.0` tag at `1558077`, its historical cohort/waiver and published Release remain unchanged. This follow-up does not retarget v2.0.0 or replace its historical benchmark/waiver evidence.
