# Polyglot Clickstream & Real-Time Feature Store — v2.0.1

[![Release v2.0.1](https://img.shields.io/badge/release-v2.0.1-blue)](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/releases/tag/v2.0.1)

Two-speed clickstream processing: millisecond online features and ONNX scoring alongside an ACID Apache Iceberg lakehouse.<br>
Java 21, MongoDB CDC and Redis Lua serve features; PySpark and DuckDB build reproducible point-in-time training datasets.<br>
Verified endpoint p95 medians: **2.59–5.84 ms** for the API and **8.50 ms** for ONNX inference.

**v2.0.1 — RELEASED** · [Release CI: **221/221 tests PASS**](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/actions/runs/47850333376) · Phase **7–10 PASS** · **48/48** SHA-256 artifacts. Phase **11 load performance DEFERRED** (optional streaming). See the [published release](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/releases/tag/v2.0.1) and [v2.0.1 release notes](docs/RELEASE-V2.0.1.md) for historical local test counts and validation boundaries.

## Architecture

```mermaid
flowchart LR
  Client --> API[Java 21 / Spring Boot API]
  API --> Mongo[(MongoDB rs0)]
  Mongo --> Hot[Python Hot CDC]
  Hot --> Redis[(Redis / atomic Lua features)]
  Redis --> API
  Score[FastAPI / ONNX Runtime] --> API
  Mongo --> Cold[Python Cold CDC]
  Cold --> Bronze[Immutable Bronze / SHA-256]
  Bronze --> Spark[PySpark / Iceberg Silver-Gold]
  Spark --> DuckDB[DuckDB / point-in-time datasets]
  DuckDB --> Train[LightGBM / ONNX export]
  Train --> Score
```

| Path | Technology roles | Verified behavior |
| --- | --- | --- |
| Online serving | Java 21 API → MongoDB → Python Hot CDC → Redis Lua; the API reads online features for clients and ONNX inference. | API and ONNX endpoint p95 medians **<10 ms**; asynchronous Hot CDC p95 **618 ms**. |
| Offline lakehouse & ML | Cold CDC → immutable Bronze + SHA-256 → PySpark / Apache Iceberg Silver–Gold monthly partitions → DuckDB PIT → LightGBM / ONNX export. | ACID snapshots, exact `DECIMAL(18,2)`, contract validation, replay and cross-engine parity. |

## Quantitative results

Cohort **`dd7374ab0d`**: medians of three complete alternating V1/V2 pairs, using the same 6,000-row core fixture and 22,832 historical rows. All strict Phase 7–10 gates pass; all **48/48 artifact references** match their SHA-256 digests.

| Metric | V1 median | V2 median | Result |
| --- | ---: | ---: | --- |
| Incremental ETL | 15.073 s | **10.460 s** | **30.61% faster** (gate ≥20%) |
| Small active files | 20 | **8** | **60.00% fewer** (gate ≥30%) |
| Active data bytes | 1,405,853 | **744,578** | **47.04% smaller** (gate ≥5%) |
| Hot CDC p95 | 1,878 ms | **618 ms** | PASS (<1,000 ms) |
| API p95: single / trending / user / product | 5.97 / 3.53 / 3.44 / 3.29 ms | **5.84 / 2.98 / 3.17 / 2.59 ms** | PASS |
| Batch ingest p95 | 157.546 ms | **13.147 ms** | **91.66% lower** |
| Batch-100 throughput | 1,009.56 event/s | **10,897.35 event/s** | PASS (≥500 event/s) |
| API peak RAM | 429,391,872 bytes | **358,717,850 bytes** | **16.46% lower** |
| ONNX inference p95 | N/A | **8.50 ms** | PASS (<20 ms) |
| Redis chaos MTTR | N/A | **6.04 s** | PASS (≤60 s) |

The API range above describes the four endpoint p95 medians, not end-to-end CDC latency. The extra **≤9.6 s ETL stretch target remains unmet**; it is not an SRS release gate. See [all three pairs and regression evidence](docs/RELEASE-V2.0.0.md) and the [complete strict comparator report](benchmarks/baselines/comparison.md). These benchmark results are local evidence, separate from the [passing v2.0.1 release CI](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/actions/runs/47850333376). The benchmark predates the final warmup/CDC reliability fixes; see the [v2.0.1 release notes](docs/RELEASE-V2.0.1.md) for validation boundaries.

## Safe quickstart

Requires Docker Engine with Compose v2 supporting `!override`, Bash, Python 3 and curl. Keep **4608 MiB free** and run batch jobs sequentially. Before the offline ML pipeline, prepare `anchors.jsonl` and export a verified observed-label cutoff as `LABEL_THROUGH`; follow the [operations prerequisites](docs/OPERATIONS.md).

```bash
make up                 # Start the core stack
make offline-pipeline   # Spark → DuckDB PIT → ML training → inference
make dlq-check          # Inspect CDC DLQ and lake quarantine
make watch-bronze       # Optional foreground watcher; run in another terminal
make test               # Run the full regression suite
make down               # Stop the core stack; preserve volumes
```

`make watch-bronze` is explicit opt-in: 60-second polling, triggered at 32 MiB unprocessed Bronze or 30-minute oldest-file age. It starts no scheduler and never launches with `make up`; see [watcher operations](docs/OPERATIONS.md#opt-in-local-bronze-automation).

Phase 11 streaming is optional and remains **DEFERRED** for this cohort: it was not opted into and lacks matched 50/100-VU evidence. Per **NFR-11.1 / §9**, hosts below **8 GiB available RAM**, or without **>20 GB free on each relevant filesystem**, must defer local streaming. The recorded final check had 9.02 GiB available RAM; low RAM is not claimed as this cohort's deferral reason.

<a id="iceberg-and-lake-dlq-replay"></a>
<a id="pit-datasets-and-ml"></a>
<a id="opt-in-observability"></a>
<a id="opt-in-exact-event-time-streaming"></a>
<a id="isolated-chaos-and-ci"></a>
Detailed [Iceberg/replay and PIT/ML commands](docs/OPERATIONS.md), [observability and isolated chaos verification](docs/TESTING.md#5-phase-10-monitoring-and-isolated-recovery), and [optional streaming operations](services/streaming-v2/README.md) are maintained in their runbooks. API defaults to loopback port 8080; credentials belong in ignored `.env` files.

## Documentation

- [SRS V2 — requirements, release gates and resource budgets](docs/SRS-V2.md)
- [Operations — startup, offline ML, DLQ and Bronze watcher](docs/OPERATIONS.md)
- [v2.0.1 release notes](docs/RELEASE-V2.0.1.md) · [Published release](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/releases/tag/v2.0.1)
- [Historical local acceptance audit — all pairs, tests and provenance](docs/RELEASE-V2.0.0.md)
- [V1 → V2 strict benchmark comparison](benchmarks/baselines/comparison.md)
- [Full documentation index](docs/README.md) · [Architecture](docs/ARCHITECTURE.md) · [Data flow](docs/DATA-FLOW.md) · [Local development](docs/LOCAL-DEVELOPMENT.md)
- [Testing](docs/TESTING.md) · [Runbook](docs/RUNBOOK.md) · [Troubleshooting](docs/TROUBLESHOOTING.md) · [Frozen V1 SRS](docs/SRS.md)
