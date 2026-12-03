# Testing & Benchmark Guide

All tests run inside isolated Docker containers against real MongoDB 7 (`rs0`), Redis 7 (`noeviction`), PySpark 3.5.3 and DuckDB engines without mocking storage engines.

## 1. V1 Suite Inventory (41 Unit & Integration Tests)

### Java Ingestion & Serving API (`services/ingestion-serving-api`, 21 Tests)
```bash
docker run --rm --network polyglotclickstreamreal-timefeaturestore_clickstream-net \
  -v "$(pwd)/services/ingestion-serving-api:/app" -w /app \
  -v maven_repo_cache:/root/.m2 \
  -e TEST_MONGO_URI="mongodb://mongodb:27017/clickstream_test_db?replicaSet=rs0" \
  -e REDIS_HOST=redis -e REDIS_PORT=6379 \
  maven:3.9.9-eclipse-temurin-21-alpine mvn -B test
```
Covers:
- `EventEnvelopeValidatorTest` (6): 7 client event types, `Decimal128`, `1e7000` overflow -> `400`, `cart_abandon` / `system_inferrer` rejection, future ts `> 5m`, empty sanitized `page_path`.
- `EventIngestionServiceBatchTest` (2): mixed batch + `MongoTimeoutException` `RETRYABLE_ERROR` vs `StorageUnavailableException`.
- `RequestBodySizeLimitFilterTest` (3): `413` for `Content-Length > 2 MiB` and chunked streams.
- `ClickstreamReplicaSetIntegrationTest` (6): live `events.watch()`, 10-thread concurrent `event_id` dedup, `$jsonSchema` double rejection, HTTP `413`, batch boundaries `0`/`501`.
- `Phase3RedisServingIntegrationTest` (2): all 5 `/api/v1/` online serving endpoints, 13-bucket trending, and `CartAbandonWorker` crash/lease recovery.
- `StorageFailureIntegrationTest` (1) & `ApiKeySecurityIntegrationTest` (1).

### Python CDC Consumers (`services/cdc-consumers`, 12 Tests)
```bash
docker run --rm --network polyglotclickstreamreal-timefeaturestore_clickstream-net \
  --entrypoint pytest \
  -v "$(pwd)/services/cdc-consumers/tests:/app/tests:ro" \
  -e TEST_MONGO_URI="mongodb://mongodb:27017/?replicaSet=rs0" \
  -e TEST_REDIS_HOST=redis \
  polyglot-cdc-consumers:latest -v /app/tests/
```
Covers: Bronze atomic write + SHA-256 + `Decimal128` serialization, independent checkpoints, `ChangeStreamHistoryLost`, contiguous Retention Gate + 2-phase crash boundary, DLQ & Oplog backfill (7 Phase 2 tests), and Lua 3-phase atomicity, OOM `noeviction` backpressure, late events, and Redis rebuild (5 Phase 3 tests).

### PySpark ETL (`pipelines/spark-etl`, 4 Tests)
```bash
docker run --rm --entrypoint pytest -m 2048m --cpus 4.0 \
  polyglot-spark-etl:latest -v tests/
```
Covers: `DECIMAL(18,2)` precision, DQ quarantine routing, late-event incremental `dynamic` partition merge, multi-cycle & cross-day funnel attribution, view-order & 24h checkout window rules, `checkout_completed` precedence, and rolling offline features.

### DuckDB Analytics & Parity (`analytics/duckdb`, 3 Tests)
```bash
docker run --rm --entrypoint pytest -m 1024m --cpus 2.0 \
  polyglot-duckdb-analytics:latest -v tests/
```
Covers: all 4 OLAP analytical SQL queries with `DECIMAL(18,2)`, Online vs Offline parity pass on `0` discrepancy and fail on artificial drift, and empty lake handling.

### Synthetic Simulator (`tools/simulator`, 1 Test)
```bash
docker run --rm --entrypoint pytest -m 256m \
  polyglot-simulator:latest -v tests/
```

## 2. Live Recovery Drills & k6 Load Benchmarks

- **Recovery Drills (DLQ Replay, Oplog Watermark Backfill, Redis Rebuild):**
  ```bash
  bash scripts/drills/run_recovery_drills.sh
  ```
- **k6 Load & Serving Latency Benchmark (with `p50`/`p95`/`p99` & `docker stats`):**
  ```bash
  bash benchmarks/run_k6_benchmark.sh
  ```
- **Measured Phase 6 Benchmark Summary (20s mixed single+batch load at 10 VUs alongside live Cold + Hot CDC):**
  - `http_reqs`: `10,252` (`509.34 req/s`, `0.00%` `http_req_failed`, `100.00%` check pass rate)
  - Single Ingest (`2,519` reqs): `p50=3.70ms`, `p95=12.95ms`, `p99=30.12ms` (SRS Sec 9 SLO `p95 < 50ms` PASS)
  - Batch Ingest `50 events/req` (`176` batches / `8,800` events): `p50=88.39ms`, `p95=299.88ms`, `p99=511.19ms` (SRS Sec 9 SLO `>= 500 events/sec` PASS)
  - Online Serving Trending (`2,519` reqs): `p50=1.37ms`, `p95=4.14ms`, `p99=11.81ms` (SRS Sec 9 SLO `p95 < 15ms` PASS)
  - Online Serving User Features (`2,519` reqs): `p50=1.66ms`, `p95=5.78ms`, `p99=11.70ms` (SRS Sec 9 SLO `p95 < 15ms` PASS)
  - Online Serving Product Features (`2,519` reqs): `p50=1.16ms`, `p95=4.47ms`, `p99=12.98ms` (SRS Sec 9 SLO `p95 < 15ms` PASS)
  - Peak observed container memory mid-run: MongoDB `118.5 MiB`, Redis `9.8 MiB`, API `390.4 MiB`, Hot CDC `32.3 MiB`, Cold CDC `24.7 MiB`, k6 `18.8 MiB` (well within Always-On budget).

## 3. Phase 8 Iceberg

CI builds both engine images and runs `scripts/run_regression_suite.sh`. Spark and DuckDB share an
isolated lake mount with networking disabled for snapshot verification. The test compares event IDs,
row counts, and decimal totals before the merge, after the merge, and after compaction.

Enable Iceberg explicitly when running the batch and analytics profiles.

```bash
docker compose --profile batch run --rm spark-etl --storage iceberg --step all
docker compose --profile analytics run --rm duckdb-analytics --storage iceberg --mode summary
docker compose --profile batch run --rm spark-etl compact
docker compose --profile batch run --rm spark-etl dlq-replay --contract-version 1.0 --limit 20
docker compose --profile batch run --rm spark-etl dlq-replay --contract-version 1.0 --limit 20 --execute
```

Spark reads the COMMITTED CDC watermarks from `BRONZE_MONGO_URI`. For an offline fixture, use
`--archive-index` with a JSON array of `batch_seq`, `prev_batch_seq`, `archive_status`, `ingest_date`,
`file_path`, `event_count`, and `sha256` records. Relative paths start at the Bronze directory.
Iceberg readers use `iceberg/generation.json` as their snapshot and checkpoint reference. The
Iceberg `bronze-to-silver` step stages Silver without publishing. The next `silver-to-gold` or
`all` invocation reprocesses committed input from the published checkpoint using the requested
ingest-date filter. Keep the same filter and archive index when finishing a staged run.
`--storage parquet` selects the original Spark and DuckDB paths and remains the default.

Replay preview uses `RECOVERED` for a proposed repair and reports zero committed recoveries.
A successful execute records the recovery in the published generation. The `iceberg/dq-report.json`
and SQLite quarantine retain validation evidence. Compaction preserves snapshot history.

Collect a matched benchmark using a fresh UTC fixture anchor.

```bash
bash benchmarks/collect_baseline.sh --phase 8 --release paired --suite core \
  --fixture /path/to/fixture --out benchmarks/raw/phase8
python3 benchmarks/compare_releases.py --phase 8 \
  --baseline benchmarks/raw/phase8/v1.json --candidate benchmarks/raw/phase8/v2.json \
  --out benchmarks/raw/phase8/comparison.md
```

The incremental runtime includes Spark startup and generation publication. Active-file metrics use
the compacted snapshot before replay. Total lake bytes include history and metadata. Recovery uses
the labeled Bronze fixtures and checks recovered event IDs, order revenue, and cart cycles.
