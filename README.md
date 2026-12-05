# Polyglot Clickstream & Real-Time Feature Store — v2.0.0

Java 21 ingestion, MongoDB CDC, Redis online features, an Apache Iceberg lakehouse and DuckDB point-in-time datasets, with optional ONNX scoring, monitoring and exact event-time streaming.

**Release acceptance: READY FOR v2.0.0 with an approved ETL waiver.** The multi-day pair passes the Iceberg file and byte targets. Incremental ETL remains 14.28% slower than V1 and is accepted only under [WAIVER-V2.0.0-ETL-01](docs/waivers/WAIVER-V2.0.0-ETL-01.md). See the [release acceptance audit](docs/RELEASE-V2.0.0.md) for CI provenance; the final source commit must pass its own CI run before publication.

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

Collection `040e7b9817` measured three alternating V1/V2 pairs. Both releases used the same 6,000-row core fixture and 22,832 archived events across four historical days. Historical rows were declared by SHA-256 in the plan before collection. Strict verification checked all 48 artifact references. V1 was frozen at tag `v1.0.0`. V2 was measured from the working tree at `b0c2230746382de8dc2e0699a4b56cd856b6ab32`.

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

Pre-push validation verified **180 distinct tests**: 45 Java, 20 CDC, 32 Spark, 12 DuckDB, 3 simulator, 12 ML, 44 harness and 12 streaming tests. The initial full invocation reached Phase 11 but its host Python lacked dependencies; those 12 tests then passed using the prepared Python environment and temporary real Redis. The new offline label-cutoff check passed in the 44-test harness rerun. Isolated chaos passed. Optional local Phase 11 broker and performance runs remained DEFERRED because available RAM was below 8 GiB. The [full comparator report](benchmarks/baselines/comparison.md) lists every threshold and check.

## Safe quickstart

Docker Engine with Compose v2 supporting `!override`, Bash, Python 3 and curl are required. Preserve **4608 MiB free** on the host; run Spark and DuckDB sequentially. The optional streaming gate requires **more than 20 GB free** on every relevant filesystem and **8 GiB available RAM**. A low-resource host must stop at `DEFERRED`; see [resource limits](docs/SRS-V2.md#9-kiến-trúc-data-contracts-bố-trí-thư-mục-và-ngân-sách). Build commands below download dependencies: run only after checking headroom.

```bash
# Unified CLI / Makefile entry points (see docs/OPERATIONS.md):
make up                 # Start core always-on stack
LABEL_THROUGH='<observed-label UTC cutoff>' make offline-pipeline
                        # Sequential Spark Iceberg -> DuckDB PIT -> ML train -> ML inference
make dlq-check          # Inspect MongoDB CDC DLQ + Spark Iceberg quarantine
make test               # Run full regression suite
```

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
  APP_STREAMING_EXACT_ENABLED=true APP_STREAMING_REDIS_HOST=streaming-redis \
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

The [GitHub Actions workflow](.github/workflows/ci.yml) builds images and runs Java, CDC, Spark, DuckDB, simulator, ML, benchmark harness, chaos and streaming tests. [CI run #18](https://github.com/minh2307/Polyglot-Clickstream-Real-Time-Feature-Store/actions/runs/47513927088) passed all five jobs, including the Phase 11 broker integration smoke, at commit `3f77831`. It predates the Iceberg/CDC optimizations in this acceptance review; use the final source commit's checks for publication. Benchmark exceptions require an explicit scoped waiver; the strict comparator remains unchanged.

## Documentation

- [Documentation index](docs/README.md), [SRS V2 and release gates](docs/SRS-V2.md), [frozen V1 SRS](docs/SRS.md).
- [Architecture](docs/ARCHITECTURE.md), [data flow](docs/DATA-FLOW.md), [local development](docs/LOCAL-DEVELOPMENT.md).
- [Operations & ML scoring guide](docs/OPERATIONS.md), [testing](docs/TESTING.md), [runbook](docs/RUNBOOK.md), [troubleshooting](docs/TROUBLESHOOTING.md).
- [v2.0.0 acceptance audit and benchmark provenance](docs/RELEASE-V2.0.0.md).
