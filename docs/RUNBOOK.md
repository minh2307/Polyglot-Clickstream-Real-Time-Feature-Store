# Operations Runbook

## 1. Retention Gate (Safe MongoDB Cleanup)

Run manually or via scheduled cron under the `maintenance` profile. The gate verifies every `bronze_archive_watermarks` batch strictly sequentially (`batch_seq`, `prev_end_cluster_time`, `archive_status=COMMITTED`, file presence, SHA-256 checksum) before setting `expires_at` (`phase_a` -> `phase_b`). If a gap or checksum mismatch is detected, it halts immediately without setting `expires_at` on events at or after the gap boundary.

```bash
docker compose --profile maintenance run --rm retention-gate
```

## 2. Dead-Letter Queue (DLQ) Inspection & Replay

Inspect `PENDING_REPLAY` events without modifying state:
```bash
docker compose --profile always-on run --rm --entrypoint python cdc-cold-consumer \
  -m cdc.dlq_replay
```

After resolving the underlying issue (e.g., transient disk permission, corrupted upstream field fixed in DLQ doc), replay pending items for a specific consumer:
```bash
# Replay Cold Consumer DLQ entries -> Bronze archive
docker compose --profile always-on run --rm --entrypoint python cdc-cold-consumer \
  -m cdc.dlq_replay --consumer cdc-cold-consumer --execute

# Replay Hot Consumer DLQ entries -> Redis Online Feature Store
docker compose --profile always-on run --rm --entrypoint python cdc-hot-consumer \
  -m cdc.dlq_replay --consumer cdc-hot-consumer --execute
```

## 3. Oplog Expiry Backfill (`ChangeStreamHistoryLost`)

When `cdc-cold-consumer` exits or logs `ChangeStreamHistoryLost` (MongoDB error code `280`), recover any events ingested since the last durable watermark:

```bash
# 1. Inspect current checkpoint readiness
docker compose --profile always-on run --rm --entrypoint python cdc-cold-consumer \
  -m cdc.oplog_backfill

# 2. Execute backfill ordered by ingested_at from last safe UTC boundary
docker compose --profile always-on run --rm --entrypoint python cdc-cold-consumer \
  -m cdc.oplog_backfill --since-utc "2026-12-01T12:00:00Z" --execute

# 3. Run Spark Bronze -> Silver -> Gold to deduplicate by event_id
docker compose --profile batch run --rm spark-etl --step all
```

## 4. Redis Total Loss / Corruption Rebuild

Reconstructs per-entity sliding windows, recent views, sessions, active carts, and approximate 5m trending buckets deterministically from MongoDB `events` (last `24h` by default) **without** corrupting `cdc_checkpoints`:

```bash
docker compose --profile always-on run --rm --entrypoint python cdc-hot-consumer \
  -m cdc.rebuild_redis --lookback-hours 24
```

## 5. PySpark Batch ETL & Late-Event Backfill

Process a specific `ingest_date` (automatically merges any late-arriving `event_date` partitions cleanly via dynamic partition overwrite) and recompute Gold marts:

```bash
docker compose --profile batch run --rm spark-etl \
  --step all --ingest-date 2026-12-01 --target-date 2026-12-01
```

## 6. DuckDB OLAP Summary & Feature Parity Verification

Always ensure `spark-etl` is not running first:
```bash
docker compose --profile analytics run --rm duckdb-analytics \
  --mode all --users user_01 --products prod_01 --as-of "2026-12-01T14:00:00Z"
```
Exit code `0` confirms `exact_discrepancy_count == 0`; exit code `2` indicates online/offline parity drift.


## 7. V2 storage and optional services

The earlier Parquet commands remain the compatibility path. Use explicit Iceberg storage for V2 generation-based reads and writes:

```bash
docker compose --profile batch run --rm spark-etl --storage iceberg --step all
docker compose --profile analytics run --rm duckdb-analytics --storage iceberg --mode summary
# Lake quarantine replay: preview by default, separate from CDC dead-letter replay in section 2.
docker compose --profile batch run --rm spark-etl dlq-replay --contract-version 1.0 --limit 20
docker compose --profile batch run --rm spark-etl dlq-replay --contract-version 1.0 --limit 20 --execute
```

Only run execute after reviewing repairs. Keep the Bronze source immutable and preserve generation/snapshots and replay provenance. Run one Spark writer and keep DuckDB jobs sequential on constrained hosts. PIT/model commands, optional monitoring and streaming startup, and the isolated chaos preflight/execute pair are in the [root quickstart](../README.md#safe-quickstart).

For total Redis loss, hold feature readiness closed until rebuild and CDC catch-up match the same durable ingest cutoff; `benchmarks/chaos.py` demonstrates this sequence exclusively on a disposable test stack. Do not run its faults against the operational volumes. An exact streaming 503 means the readiness lease or requested finalized cutoff is unavailable; check bridge, Kafka/Registry, worker and streaming Redis before reopening reads.
