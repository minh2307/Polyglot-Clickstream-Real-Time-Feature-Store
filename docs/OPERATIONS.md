# Unified Operations, ML Scoring & Scheduling Guide

This document complements [ARCHITECTURE.md](./ARCHITECTURE.md) and [RUNBOOK.md](./RUNBOOK.md) with the unified `Makefile` / `scripts/pipeline.sh` operational entry points, real-time ONNX scoring guarantees, production Spark scheduling boundaries, and client-side micro-signal extensibility.

---

## 1. Unified Operations Entry Points

All common lifecycle workflows are exposed through [Makefile](../Makefile) and [scripts/pipeline.sh](../scripts/pipeline.sh) (`set -euo pipefail`). Offline containers always run **strictly sequentially** to stay within an 8 GiB host RAM envelope and verify `>= 4,608 MiB` free disk space on `/`.

| Target / Command | Purpose | Underlying Execution |
| :--- | :--- | :--- |
| `make up` | Start core always-on stack | `APP_REDIS_ENABLED=true APP_ABANDON_WORKER_ENABLED=true docker compose --profile always-on up -d --build` |
| `make down` | Stop core stack, keep volumes | `docker compose --profile always-on down` |
| `make offline-pipeline` | Sequential Iceberg → PIT → ML publish | `bash scripts/pipeline.sh offline` |
| `make dlq-check` | Unified Mongo CDC DLQ + Lake quarantine check | `bash scripts/pipeline.sh dlq-check` |
| `make watch-bronze` | Explicit opt-in file watcher, 32 MiB or 30 min | `python3 scripts/bronze_watcher.py` |
| `make test` | Full regression suite | `bash scripts/run_regression_suite.sh` |
| `make lint` | Python static lint (if `ruff` installed) | `ruff check --config pyproject.toml services pipelines analytics tools benchmarks` |

### `make offline-pipeline` Sequential Chain

`make offline-pipeline` is the built-in sequential CLI entry point. Operators prepare explicit anchor records under `ML_ARTIFACT_DIR` (`ML_ANCHORS_NAME`, default `anchors.jsonl`, or script `--anchors`) and provide the observed-label cutoff below. Production scheduling is external: an Airflow DAG or Kubernetes `CronJob` invokes these CLI commands for 15–60 minute Bronze → Silver runs and nightly Gold/compaction, and owns retries and alerting.

Training requires an explicit UTC cutoff through which labels are observable in the source snapshot. Set `LABEL_THROUGH` when using Make, or pass `--label-through` to the script. For example, after verifying that source labels are complete through the chosen timestamp:

```bash
LABEL_THROUGH='2026-12-05T00:00:00Z' make offline-pipeline
# Equivalent:
bash scripts/pipeline.sh offline --label-through '2026-12-05T00:00:00Z'
```

Choose the timestamp from source completeness evidence; the current wall clock alone does not establish observed labels. Missing cutoffs fail before any containers start.

1. **Spark Iceberg ETL (`spark-etl --storage iceberg --step all`):** Ingests committed Bronze JSONL watermarks, enforces contract `1.0`, merges Silver/Gold Iceberg tables, and atomically publishes `data/lake/iceberg/generation.json`. Container exits and frees `2,048 MiB` budget before the next stage.
2. **Snapshot Gate (`generation.json`):** Validates that `generation > 0`, `tables.events.snapshot_id > 0`, and the referenced Iceberg metadata file exist on disk (fails fast if missing or invalid—never reuses stale snapshots).
3. **DuckDB PIT Dataset (`duckdb-analytics --mode pit-dataset`):** Pins `iceberg_scan(..., snapshot_from_id = ?)` to that exact `snapshot_id`, reads `/artifacts/anchors.jsonl`, and writes `pit.jsonl` + `pit.jsonl.manifest.json` (`ASOF LEFT JOIN`, zero future leakage).
4. **SHA-256 Gate & ONNX Training (`ml-training`):** Verifies `sha256(pit.jsonl) == manifest.dataset_sha256` and `manifest.snapshot_id == snapshot_id`, trains LightGBM, exports ONNX (`float[None, 6]`), verifies LightGBM–ONNX probability parity (`<= 1e-4`), and atomically stages the verified bundle (`model.onnx` + `manifest.json`) to `${ML_MODEL_DIR:-./data/ml/model}`.
5. **Inference Reload (`ml-inference`):** Recreates `ml-inference` (`--force-recreate --no-deps`) and polls `/health` until the container confirms startup SHA-256 and ONNX schema validation passed.

### `make dlq-check` Unified Failure Inspection

Inspects both failure stores in one summary table without modifying state:
- **MongoDB CDC (`dead_letter_events`):** Total records, `PENDING_REPLAY` vs `REPLAYED`, breakdown by `(error_type, consumer_name, status)`, and latest `failed_at`.
- **Spark Iceberg (`data/lake/iceberg/quarantine.sqlite3` + `generation.json`):** Total quarantined rows, un-replayed rows (excluding `(quarantine_id, contract_version)` pairs recorded in `generation.json.replayed`), breakdown by `reason_code`, and latest `quarantined_at`.

If either store is uninitialized or MongoDB is stopped, `dlq-check` reports `NOT_INITIALIZED` / `NOT_INITIALIZED_OR_STOPPED` with actionable next-step guidance.

---

## 2. Real-Time ML Scoring Flow (ONNX Runtime)

Online cart-abandonment scoring is served by `services/ml-inference` (`POST /api/v2/ml/cart-abandonment/score`) backed by `services/ingestion-serving-api` and Redis:

```text
Caller ─▶ POST /api/v2/ml/cart-abandonment/score {user_id, product_id}
           │
           ├─ 1. Lock single UTC cutoff (`as_of`) for the request
           ├─ 2. Parallel async reads (asyncio.gather, timeout = ML_FEATURE_TIMEOUT_SECONDS = 0.10s):
           │      ├── GET /api/v1/features/users/{userId}?as_of=<cutoff>
           │      │     └─ Redis Lua `query_rolling_features.lua` (1 round-trip)
           │      └── GET /api/v1/features/products/{productId}?as_of=<cutoff>
           │            └─ Redis Lua `query_rolling_features.lua` (1 round-trip)
           ├─ 3. Verify response `as_of == cutoff`, identity match, finite non-negative values
           ├─ 4. Assemble 6-element float32 vector in contract order:
           │      [total_views_1h, search_count_1h, cart_add_count_24h,
           │       view_count_1h, cart_count_1h, view_to_cart_rate_1h]
           └─ 5. Score via startup SHA-256-verified ONNX Runtime (`CPUExecutionProvider`, 1/1 thread)
                  └─ Return {risk, model_version, as_of}
```

- **Measured latency & error budget:** In paired collection `b786773fde` (`benchmarks/baselines/v2.json`), the median of three ML score p95 values was `7.52 ms`, with zero measured HTTP errors. The feature-read timeout is `100 ms` (`0.10 s`).
- **Fail-closed contract:** On timeout (`> 100 ms`), HTTP/Redis failure, non-finite/negative values, or `as_of`/identity mismatch, `ml-inference` **never substitutes `0` or stale defaults**. It cancels pending tasks and returns `HTTP 503` with `{"error": "DEPENDENCY_UNAVAILABLE", "trace_id": "<hex>"}` and header `X-Trace-Id`.
- **Optional Exact Trending Decoupling:** In the core Java API (`ingestion-serving-api`), the secondary `streaming-redis` client (`ExactTrendingRedis`) is gated behind `APP_STREAMING_EXACT_ENABLED=true` and non-blank `APP_STREAMING_REDIS_HOST`. When disabled (default `always-on` profile), zero connections or warning logs hit `streaming-redis`, and `GET /api/v1/trending/products?precision=exact` fails closed with `HTTP 503` (`STORAGE_UNAVAILABLE`).

---

## 3. Production Spark ETL Scheduling & Component Boundaries

The `Makefile` and `scripts/pipeline.sh` targets are portable CLI entry points meant to be invoked by production schedulers (**Airflow DAGs**, **Dagster assets**, or **Kubernetes `CronJob`s**) across four distinct operational triggers:

| Trigger Mode | Cadence / Condition | Command / Action |
| :--- | :--- | :--- |
| **1. Scheduled** | Bronze → Silver every 15–60 min; nightly Gold + compaction | `spark-etl --storage iceberg --step all` and nightly `spark-etl compact` |
| **2. Data-driven** | Cold CDC committed Bronze watermark / file-arrival threshold (e.g., 64–128 MB) | Trigger `spark-etl --storage iceberg --step all` only when new committed batches cross threshold (avoids idle JVM polling) |
| **3. Pre-ML Retraining** | Prior to periodic model refresh | Pin Iceberg `events` `snapshot_id` from `generation.json` → `duckdb-analytics --mode pit-dataset` → `ml-training` → `ml-inference` (`make offline-pipeline`) |
| **4. Ad-hoc / Recovery** | After contract rule updates or late-event backfill | `spark-etl dlq-replay --contract-version 1.0 --limit N [--execute]` or scoped `INGEST_DATE`/`TARGET_DATE` backfill |

### Opt-in local Bronze automation

`make watch-bronze` runs a foreground, stdlib-only Python 3 watcher. It polls
`data/lake/bronze/ingest_date=*/*.jsonl` every 60 seconds; temporary files are
ignored. It launches `docker compose --profile batch run --rm spark-etl --storage
iceberg --step all` when **unprocessed** bytes reach **32 MiB** or the oldest
unprocessed file reaches **30 minutes**. No watcher starts with `make up`, and no
Compose profile includes it. Stop it before collecting benchmarks.

```bash
make watch-bronze
make watch-bronze WATCH_BRONZE_ARGS='--interval-seconds 60 --min-bytes 33554432 --max-age-seconds 1800'
python3 scripts/bronze_watcher.py --once --dry-run
# cron alternative: check thresholds every minute, or install the same command in a systemd timer
* * * * * cd /path/to/repo && /usr/bin/python3 scripts/bronze_watcher.py --once
# Fixed 30-minute schedule, sharing the same non-blocking Spark lock:
*/30 * * * * cd /path/to/repo && flock -n /tmp/clickstream-spark-etl.lock docker compose --profile batch run --rm spark-etl --storage iceberg --step all
```

The watcher and `make offline-pipeline` share `/tmp/clickstream-spark-etl.lock`.
Use this same `flock -n` wrapper for manual Spark/compaction runs; an unwrapped
Docker command does not participate in the lock. Contention skips a poll;
failures leave files pending for a later poll. At least 4,608 MiB free on `/` is
required before launch. No overlapping Spark containers are queued by the watcher.

State is stored atomically at `data/state/bronze_watcher_state.json` (Git-ignored),
using relative file names, byte sizes and nanosecond mtimes. Files arriving or
changing during a run remain pending. Only successful runs with a matching SHA-256 in the published Iceberg generation checkpoint advance state; files outside an inherited `INGEST_DATE` scope or awaiting a committed watermark remain pending.
`--dry-run` uses a separate `.dry-run` state file, so repeated simulations are
deterministic and never consume real work. Use `--bronze-dir`, `--state-file` and
`--lock-file` for isolated tests; production callers must share the default lock.
A custom `--bronze-dir` requires a matching Compose volume override; the default Compose file mounts this repository’s `data/lake`.

The watcher runs Spark only. **`make offline-pipeline` additionally requires valid
anchor records and an observed-label cutoff (`LABEL_THROUGH` / `--label-through`)
before PIT/ML stages run.** See the sequential chain above; file arrival alone
does not supply these inputs.

### Component Boundary Matrix

| Component | Engine / Store | Latency Profile | Primary Responsibility |
| :--- | :--- | :--- | :--- |
| **Hot CDC + Redis Lua** | Python + Redis 7 (`noeviction`) | `< 15 ms` online read p95 (1.66 ms trending median in `b786773fde`); `619 ms` median CDC lag p95 | Exact rolling-window online features, recent views, session/cart state, approximate trending |
| **Cold CDC** | Python + MongoDB `rs0` oplog | Buffered flush (`5 s` / `500` events) | Immutable Bronze JSONL archive + SHA-256 `bronze_archive_watermarks` |
| **Spark Iceberg ETL** | PySpark 3.5.3 + Iceberg 1.10.0 | Seconds to minutes (`10.90 s` incremental benchmark; no waiver) | Contract validation, deterministic dedup/conflict resolution, ACID `MERGE`, Gold tables, `rewrite_data_files` compaction, SQLite quarantine |
| **DuckDB OLAP / PIT** | DuckDB 1.4.3 (`iceberg` ext) | Sub-second to seconds (`768 MB` cap) | Ad-hoc OLAP summaries, Online/Offline feature parity audits, leakage-free `ASOF LEFT JOIN` PIT dataset generation |

> **Why Spark stays outside the online serving path:** The measured incremental Spark median is `10.90 s`; Redis Lua supplies online features. See the [current strict acceptance report](RELEASE-V2.0.0.md) for timing and gate evidence.

---

## 4. Extensibility Pattern: Client Misclick Filtering & Prefetch Buffer Re-ranking

Mobile/web e-commerce feeds (e.g., Shopee-style discovery feeds) frequently suffer from accidental taps ("misclicks") and sudden visual card jumps if re-ranking mutates visible viewport items. This architecture supports extending the pipeline **without breaking `v1.0` schemas**:

1. **Client Micro-Signal Capture:** The client/edge SDK tracks local interaction telemetry (`dwell_time_ms`, `scroll_depth_pct`, and active interactions such as image swipes or spec expansions).
2. **Bounce Filtering via Hot CDC -> Redis (`bounce_view`):**
   - Quick-back exits (e.g., `dwell_time < 2–3 s` with `0%` scroll depth and zero active engagement) are tagged as `bounce_view` (either emitted as an extended signal or suppressed client-side before emitting `product_view`, while keeping `v1.0` `product_view` semantics clean).
   - Hot CDC updates or suppresses the corresponding Redis rolling ZSETs within the sub-second Hot CDC path (tens of milliseconds to `< 1,000 ms` SLO), preventing misclicks from polluting 1h/24h user vectors (`total_views_1h`) or inflating trending leaderboards.
3. **Zero-Jank On-Device Buffer Re-ranking (`< 16 ms` Frame Budget):**
   - When new features or scores return, the client applies lightweight on-device re-ranking strictly within `< 16 ms` (one 60 Hz frame) **only to unrendered items in the client RAM prefetch buffer** (`index >= N + 3` below the active viewport) combined with an asynchronous background tail refresh.
   - Cards already rendered (`0 .. N+2`) are never reordered in place, eliminating layout shift while keeping upcoming feed items responsive to real intent.
