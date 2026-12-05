# Polyglot Clickstream & Real-Time Feature Store — v2.0.0

Java 21 ingestion, MongoDB CDC, Redis online features, an Apache Iceberg lakehouse and DuckDB point-in-time datasets, with optional ONNX scoring, monitoring and exact event-time streaming.

**Release candidate: BLOCKED.** Functional CI is green and final paired evidence is now available, but Phase 8 ETL/file/bytes targets and Phase 10 CDC lag fail. The optional Phase 11 performance gate is DEFERRED. See the [release acceptance audit](docs/RELEASE-V2.0.0.md) before tagging a release. The latest verified [CI run #14](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/actions/runs/47379233467) passed the full regression script, isolated chaos and Phase 11 integration smoke at commit `a0c45331abdada4268b8d12cdaaf23fcc6d92ba7`.

## Architecture

```mermaid
flowchart LR
  Client --> API[Java 21 / Spring Boot API]
  API --> Mongo[(MongoDB rs0)]
  Mongo --> Hot[Hot CDC / Redis Lua]
  Hot --> Redis[(Redis online features)]
  Redis --> API
  Mongo --> Cold[Cold CDC / SHA-256 checkpoints]
  Cold --> Bronze[Immutable Bronze JSONL]
  Bronze --> Spark[Spark / contracts / DLQ replay]
  Spark --> Iceberg[(Iceberg Silver and Gold)]
  Iceberg --> DuckDB[DuckDB ASOF JOIN / PIT]
  DuckDB --> Train[Offline LightGBM to ONNX]
  Train --> Score[FastAPI ONNX scoring]
  Score --> API
  Mongo -. optional bridge .-> Broker[Redpanda / Schema Registry]
  Broker --> Worker[Event-time worker]
  Worker --> Exact[(Separate exact Redis)]
  Exact --> API
  API -. metrics .-> Monitor[Optional Prometheus / Grafana]
```

| Phase | Capabilities |
| --- | --- |
| 7 | Java 21 virtual threads, unordered MongoDB bulk ingestion, Redis Lua token bucket, rolling-window feature reads and matched benchmark harness. |
| 8 | Local HadoopCatalog Iceberg, versioned data contracts, immutable Bronze, idempotent quarantine replay, MERGE and snapshot verification in Spark and DuckDB. Parquet remains available. |
| 9 | DuckDB `ASOF LEFT JOIN` PIT datasets, future-data exclusion, offline LightGBM training, decoupled ONNX FastAPI inference, approved one-way search mappings and rollback. |
| 10 | Opt-in Prometheus/Grafana, end-to-end `trace_id`, readiness-gated Redis rebuilding and isolated `chaos_verify.sh` fault tests. |
| 11 | Opt-in Redpanda, backward-compatible Avro Schema Registry, durable offset commits, separate Redis projection and finalized exact event-time trending. |

## Quantitative results

Final paired collection `37047f54b7` completed on 2026-12-05: 6,000 fixture rows, seed 4207, three alternating pairs (V1→V2, V2→V1, V1→V2), identical request plan and resource limits. V1 is tag `v1.0.0` / `ea5d070…`; V2 is a source snapshot of the current working tree at HEAD `a0c4533…`. The raw source/JAR/harness/model hashes preserve dirty-tree provenance. All **48 referenced artifact files** passed SHA-256 verification. [Full strict Phase 10 report](benchmarks/baselines/comparison.md) and [acceptance audit](docs/RELEASE-V2.0.0.md).

Change below is `100 × (V2 − V1) / V1`; negative latency/RAM changes are improvements. The comparator instead reports positive percentages for improvements in either direction. Each row is a median of the three measured runs; absolute gates also apply to each run.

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

**Acceptance: BLOCKED.** Phase 7 passes. Phase 8 fails incremental ETL (20,082.98 vs 13,031.39 ms), small active files (5 vs 4), and active bytes (632,883 vs 277,634). Phase 10 additionally fails hot CDC lag: V2 runs are 2,720 / 3,081 / 3,402 ms, all above the <1,000 ms SLO. No accepted events were lost; PIT/Redis discrepancies and chaos duplicate side effects are zero. Phase 9-specific scoring, model parity and search checks pass, but its cumulative gate inherits the Phase 8 FAIL.

ML uses a small synthetic PIT training fixture exported from an actual pinned Iceberg snapshot with labels derived from later cart outcomes; these measurements establish contract/parity/latency, not production predictive quality. The earlier standalone chaos result **6.01 s** remains valid for that isolated 15-event run. The final three paired-run chaos MTTRs are 5,522.37 / 5,503.62 / 5,933.95 ms (median **5.52 s**); no V1 MTTR exists, so no relative gain is claimed.

Local full regression on 2026-12-05 passed **151/151 cases**, with no failures/skips; after the collector-only path fix, all **31 harness tests** pass. CI #14 independently passed core/chaos and Phase 11 smoke. Local optional Phase 11 broker/performance collection remains **DEFERRED** because available RAM is <8 GiB; this optional defer does not fail the core gate. The four actual core metric failures above do.

## Safe quickstart

Docker Engine with Compose v2 supporting `!override`, Bash, Python 3 and curl are required. Preserve **4608 MiB free** on the host; run Spark and DuckDB sequentially. The optional streaming gate requires **more than 20 GB free** on every relevant filesystem and **8 GiB available RAM**. A low-resource host must stop at `DEFERRED`; see [resource limits](docs/SRS-V2.md#9-kiến-trúc-data-contracts-bố-trí-thư-mục-và-ngân-sách). Build commands below download dependencies: run only after checking headroom.

```bash
df -h /
cp -n .env.example .env
docker compose --profile '*' config --quiet
APP_REDIS_ENABLED=true APP_ABANDON_WORKER_ENABLED=true \
  docker compose --profile always-on up -d --build
curl -fsS http://127.0.0.1:8080/actuator/health
# Preserve volumes when stopping:
docker compose --profile always-on down
```

The API defaults to loopback port 8080. Set `API_HOST_PORT` and update probes together when using another port. The minimal `phase1` profile keeps Redis and the abandon worker disabled. The limiter is opt-in via `APP_RATE_LIMIT_ENABLED=true` and requires Redis. Credentials belong in ignored `.env` files.

### Iceberg and lake DLQ replay

```bash
docker compose --profile batch run --rm spark-etl --storage iceberg --step all
docker compose --profile analytics run --rm duckdb-analytics --storage iceberg --mode summary
# Preview, then execute deterministic repairs only after reviewing the preview:
docker compose --profile batch run --rm spark-etl dlq-replay --contract-version 1.0 --limit 20
docker compose --profile batch run --rm spark-etl dlq-replay --contract-version 1.0 --limit 20 --execute
```

Lake quarantine replay is distinct from Mongo CDC `dead_letter_events` replay; the latter is documented in the [runbook](docs/RUNBOOK.md).

### PIT datasets and ML

Prepare `anchors.jsonl` in `${ML_ARTIFACT_DIR:-./data/ml}` using the anchor contract in [SRS Phase 9](docs/SRS-V2.md#6-phase-9--point-in-time-feature-store-và-ml-consumer-thời-gian-thực). Use the published events snapshot ID from `data/lake/iceberg/generation.json`, not a timestamp.

```bash
SNAPSHOT_ID=123  # Replace with the published events snapshot ID.
docker compose --profile analytics run --rm duckdb-analytics \
  --storage iceberg --mode pit-dataset --snapshot-id "$SNAPSHOT_ID" \
  --anchors /artifacts/anchors.jsonl --output /artifacts/pit.jsonl
docker compose --profile ml run --rm ml-training --dataset /artifacts/pit.jsonl \
  --output /artifacts/model --model-version model-v1
docker compose --profile ml up -d --build ml-inference
```

Scoring and search normalization endpoints listen internally on `ml-inference:8000`; the model bundle is validated at startup. See [ML and search verification](docs/TESTING.md#4-phase-9-point-in-time-data-scoring-and-search-recovery) for label availability, mapping publication and rollback.

### Opt-in observability

Set `GRAFANA_ADMIN_PASSWORD` in your environment before startup. Start the core stack first.

```bash
docker compose --profile observability up -d --build prometheus grafana clickstream-metrics
```

Prometheus and Grafana bind to loopback ports 9090 and 3000. The API and CDC propagate `X-Trace-Id` / `trace_id`; see [observability and chaos](docs/TESTING.md#5-phase-10-monitoring-and-isolated-recovery).

### Opt-in exact event-time streaming

```bash
python3 benchmarks/streaming_preflight.py && \
  APP_REDIS_ENABLED=true APP_ABANDON_WORKER_ENABLED=true \
  docker compose --profile always-on --profile streaming-v2 up -d --build
curl -fsS 'http://127.0.0.1:8080/api/v1/trending/products?precision=exact'
```

The preflight exits 2 with `DEFERRED` when disk ≤20 GB or RAM is insufficient. Kafka `redpanda:9092`, Registry `http://redpanda:8081` and `streaming-redis:6379` are internal endpoints. Exact queries return 503 until a cutoff is finalized; the default trending route stays approximate. [Streaming operations and limitations](services/streaming-v2/README.md).

### Isolated chaos and CI

Use a fresh project/output path. Preflight is read-only; `--execute` applies faults exclusively to the disposable test stack after isolation checks.

```bash
scripts/chaos_verify.sh --project phase10-chaos-release --fixture benchmarks/fixtures/phase10 \
  --out benchmarks/raw/phase10-release/chaos.json
scripts/chaos_verify.sh --project phase10-chaos-release --fixture benchmarks/fixtures/phase10 \
  --out benchmarks/raw/phase10-release/chaos.json --execute
# Full regression requires the locally built CI images, Maven cache and sufficient headroom:
RUN_PHASE10_CHAOS=1 RUN_PHASE11_TESTS=1 bash scripts/run_regression_suite.sh
# Fast harness checks:
python3 -m unittest discover -s benchmarks/tests -v
```

The [GitHub Actions workflow](.github/workflows/ci.yml) builds images and runs Java, CDC, Spark, DuckDB, simulator, ML, benchmark harness, chaos and streaming tests. A green functional CI does not waive benchmark acceptance gates.

## Documentation

- [Documentation index](docs/README.md), [SRS V2 and release gates](docs/SRS-V2.md), [frozen V1 SRS](docs/SRS.md).
- [Architecture](docs/ARCHITECTURE.md), [data flow](docs/DATA-FLOW.md), [local development](docs/LOCAL-DEVELOPMENT.md).
- [Testing](docs/TESTING.md), [operations](docs/RUNBOOK.md), [troubleshooting](docs/TROUBLESHOOTING.md).
- [v2.0.0 acceptance audit and benchmark provenance](docs/RELEASE-V2.0.0.md).
