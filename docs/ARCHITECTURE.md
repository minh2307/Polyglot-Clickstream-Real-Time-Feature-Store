# System Architecture

## V2 capabilities and acceptance

The [current architecture overview](../README.md#architecture) includes Java 21 virtual threads, unordered bulk ingestion, Redis Lua rate limiting, Iceberg Silver/Gold with versioned contracts and quarantine replay, DuckDB ASOF PIT datasets, offline LightGBM→ONNX and internal FastAPI scoring/search, optional Prometheus/Grafana and trace propagation, and optional Redpanda/Registry with a separate exact Redis projection. MongoDB remains the source of truth. API reads do not run batch engines.

Iceberg is an explicit storage choice; Parquet remains the default compatibility path. Spark 3.5.3 uses the pinned Iceberg 1.10.0 runtime; DuckDB is pinned to 1.4.3 with packaged Iceberg/Avro/httpfs extensions. Run these jobs sequentially. The streaming lease and finalized cutoff gate exact queries; the default route stays `5m_bucket_13_approx`.

Functional implementation does not certify every performance gate: see the [v2.0.0 audit](RELEASE-V2.0.0.md). The diagram below describes the original Parquet path; Iceberg and optional branches are shown in the linked overview.

## 1. Architectural Rationale (Polyglot by Design)

Each engine owns a strictly scoped workload rather than forcing one store to serve conflicting OLTP, real-time serving, batch transformation, and OLAP patterns:

```
Clients / Simulator
        │ HTTP POST /api/v1/events(/batch) (X-API-Key, 2 MiB limit)
        ▼
┌───────────────────────────────────────────┐
│ Spring Boot 3 / Java 21 Ingestion &       │◄── GET /api/v1/{trending,features,users,sessions}
│ Online Feature Serving API (port 8080)    │◄── CartAbandonWorker (60s lease state machine)
└───────┬───────────────────────────┬───────┘
        │ WriteConcern.ACKNOWLEDGED │ Read/Lua
        ▼                           │
┌───────────────────────┐           │
│ MongoDB 7 Replica Set │           │
│ `rs0` (Source of Truth│           │
│ + 256MB Oplog)        │           │
└──┬─────────────────┬──┘           │
   │ Change Stream   │ Change Stream│
   ▼                 ▼              ▼
┌────────────────┐ ┌────────────────────┐
│ cdc-cold-      │ │ cdc-hot-consumer   │
│ consumer       │ │ (Lua 3-phase atom) │
│ (Bronze +      │ └─────────┬──────────┘
│  Watermarks)   │           ▼
└───────┬────────┘ ┌────────────────────┐
        │          │ Redis 7            │
        ▼          │ (`noeviction`, AOF)│
┌───────────────────────────────────────┐
│ Data Lake (./data/lake)               │
│ bronze/ -> quarantine/                │
│         -> silver/events (Parquet)    │
│         -> gold/{funnel,features}     │
└───────┬──────────────────────┬────────┘
        │ Batch (profile)      │ OLAP + Parity (profile)
        ▼                      ▼
┌────────────────┐   ┌──────────────────┐
│ PySpark 3.5.3  │   │ DuckDB 1.4.3     │
│ `spark-etl`    │   │ `duckdb-analytics│
│ (local[4])     │   │ (768MB limit)    │
└────────────────┘   └──────────────────┘
```

## 2. Docker Compose Profiles & Resource Budget

To coexist safely on a 15 GiB RAM developer workstation alongside Ubuntu desktop and IDE workloads, heavy batch and analytics services use separate Compose profiles and MUST run sequentially rather than concurrently:

| Profile | Service | Container Name | Memory Limit | CPU Limit | Execution Model |
| :--- | :--- | :--- | :---: | :---: | :--- |
| `always-on` | `mongodb` | `clickstream-mongodb` | `1024m` | `2.0` | Always-On daemon (`rs0`, `--oplogSize 256`) |
| `always-on` | `redis` | `clickstream-redis` | `384m` (`256mb` maxmemory) | `1.0` | Always-On daemon (`noeviction`, AOF `everysec`) |
| `always-on` | `ingestion-serving-api` | `clickstream-api` | `768m` | `2.0` | Always-On API + `CartAbandonWorker` |
| `always-on` | `cdc-cold-consumer` | `clickstream-cdc-cold` | `256m` | `1.0` | Always-On Change Stream consumer |
| `always-on` | `cdc-hot-consumer` | `clickstream-cdc-hot` | `256m` | `1.0` | Always-On Change Stream consumer |
| `maintenance` | `retention-gate` | *(ephemeral)* | `256m` | `1.0` | Scheduled / manual maintenance job |
| `batch` | `spark-etl` | `clickstream-spark-etl` | `2048m` (`1280m` driver) | `4.0` | Ephemeral sequential batch ETL (`local[4]`) |
| `analytics` | `duckdb-analytics` | `clickstream-duckdb-analytics` | `1024m` (`768MB` SQL limit) | `2.0` | Ephemeral sequential OLAP & Parity check |
| `tools` | `simulator` | `clickstream-simulator` | `256m` | `1.0` | On-demand synthetic traffic generator |
| `benchmark` | `k6` | `clickstream-k6` | `256m` | `1.0` | On-demand load/latency benchmark runner |

Host-bound ports listen exclusively on `127.0.0.1` (`${MONGO_HOST_PORT:-27017}`, `${REDIS_HOST_PORT:-6379}`, `${API_HOST_PORT:-8080}` override to a free port if `8080` is occupied).

## 3. Reliability & Safety Invariants

1. **No Raw Document Eviction Before Durable Bronze Archival:** Ingestion omits `expires_at`. Only `retention-gate` sets `expires_at` after verifying contiguous `batch_seq`, `prev_end_cluster_time`, `COMMITTED` status, Bronze file presence, and SHA-256 digests.
2. **Independent Consumer Checkpoints:** `cdc-cold-consumer` and `cdc-hot-consumer` maintain separate documents in `cdc_checkpoints`; Redis stalls never block Bronze archival and vice versa.
3. **Strict Financial Precision:** Money fields traverse Java `BigDecimal` -> MongoDB `Decimal128` -> Bronze decimal string -> PySpark `DECIMAL(18, 2)` -> DuckDB `DECIMAL(18, 2)` without floating-point arithmetic, and Redis cart counters use integer scale-2 minor units.
4. **Redis Fail-Closed Backpressure:** Redis runs with `maxmemory-policy noeviction`. On Redis `OOM`, `HotRedisSink` halts checkpoint commits instead of routing events to DLQ or dropping updates.
