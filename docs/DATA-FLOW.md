# Data Flow, Schemas & Feature Semantics

## 1. Ingestion & Envelope Contract

Public ingestion (`POST /api/v1/events`, `POST /api/v1/events/batch`) enforces:
- `event_id`: `^evt_[a-zA-Z0-9_-]{8,64}$` (unique index in MongoDB `events`)
- `schema_version`: `MAJOR.MINOR` (currently `"1.0"`)
- `event_type` (public): `product_view`, `search_query`, `filter_applied`, `add_to_cart`, `remove_from_cart`, `checkout_started`, `checkout_completed`
- `source` (public): `web_client`, `mobile_client`, `simulator` (`cart_abandon` + `system_inferrer` are rejected on public APIs)
- `event_timestamp`: ISO-8601 UTC, rejected if `> 5 minutes` in the future
- Request payload cap: `2 MiB` enforced on both `Content-Length` headers and chunked streams (`413 PAYLOAD_TOO_LARGE`)

## 2. Cold Path: MongoDB -> Bronze -> Silver -> Gold

### Bronze (`data/lake/bronze/ingest_date=YYYY-MM-DD/events_<epoch_ms>_<seq>.jsonl`)
- Buffered up to `500` events or `5.0s` idle flush.
- Written atomically via `.tmp -> flush() -> os.fsync() -> os.replace() -> dir fsync`, followed by SHA-256 checksum verification and committed to `bronze_archive_watermarks`.
- `Decimal128` fields (`price`, `unit_price`, `cart_value`, `total_amount`) serialize as exact decimal strings.

### Silver (`data/lake/silver/events/event_date=YYYY-MM-DD/*.parquet`)
- Parsed by `etl.bronze_to_silver` with explicit DQ validation:
  - Corrupt JSON, missing required envelope keys, unknown `event_type`, negative/malformed money, or invalid `items[]`/`abandoned_items[]` rows route to `data/lake/quarantine/ingest_date=YYYY-MM-DD/` with `quarantine_reason`.
- Normalizes `search_keyword` (`TRIM(LOWER(keyword))`), computes `ingestion_lag_ms` (exact integer millisecond difference between `ingested_at` and `event_timestamp`), and sets `is_late_event = ingestion_lag_ms > 300000`.
- Deduplicates by `event_id` (`ORDER BY ingested_at DESC`).
- Incremental `--ingest-date` runs stage any existing impacted `event_date` Silver partitions first before `partitionOverwriteMode=dynamic` writes so late-arriving events merge cleanly without wiping earlier records in that `event_date` partition.

### Gold (`data/lake/gold/*.parquet`)
- `conversion_funnel_daily/event_date=YYYY-MM-DD/`:
  - Grain: `(session_id, cart_cycle)` using gaps-and-islands cycle transitions (only incrementing when a non-closing action follows a prior closer, so late `checkout_completed` races stay paired with `cart_abandon` on the same cycle and `CHECKOUT_COMPLETED` takes precedence).
  - Reads `[target_date - 1d, target_date + 1d]` for 24h cross-day attribution to `DATE(funnel_first_event_ts UTC)`.
- `offline_user_features/as_of_date=YYYY-MM-DD/` and `offline_product_features/as_of_date=YYYY-MM-DD/`:
  - Inclusive windows `[as_of_ms - window_ms, as_of_ms]` (`1h = 3,600,000 ms`, `24h = 86,400,000 ms`).

## 3. Hot Path: MongoDB -> Redis Online Features & Cart Abandonment

`cdc-hot-consumer` executes `services/cdc-consumers/src/cdc/lua/process_event.lua`:
1. **Validate-Before-Mutate:** Rejects malformed input with `INVALID_LUA_INPUT` (routed to DLQ) before touching any Redis key; idempotency checks `processed:hot:{event_id}` (`72h` TTL) last after all mutations succeed.
2. **Per-Entity Sliding Windows:** Exact Sorted Sets (`event_id` member, `event_ts_ms` score) pruned lazily/actively (`feature:user:{id}:{views,searches}`, `feature:user:{id}:cart_adds`, `feature:product:{id}:{views,cart_adds}`). Late events (`now_ms - event_ts_ms > window_ms`) are skipped from 1h/24h windows without rejecting cart state updates.
3. **Global Trending (Approximate):** `13` x 5-minute buckets (`trending:products:5m:{bucket_epoch}`, weights: `view=1`, `add=3`, `checkout_started=4`, `checkout_completed=5` per unique product per event) queried via `query_trending_1h.lua` `ZUNIONSTORE` cache (`5s` TTL, granularity `5m_bucket_13_approx`).
4. **Cart State Machine & Worker:** `CartAbandonWorker` claims idle `ACTIVE`/`CHECKOUT_STARTED` carts via `claim_abandon_candidates.lua` (`ABANDON_EMIT_PENDING` + 60s lease), persists deterministic `evt_abandon_<session>_c<cycle>` (`DuplicateKeyException` safe) to MongoDB, and confirms Redis `ABANDONED` via `confirm_abandon_emitted.lua`.

## 4. Online / Offline Feature Parity Definition

`analytics.feature_parity` compares Redis Serving APIs (`/api/v1/features/users/{id}?as_of=...`, `/api/v1/features/products/{id}?as_of=...`) against DuckDB SQL directly over Silver Parquet at identical `as_of` UTC timestamps:
- **Exact Features (Required `0` Discrepancy):** `total_views_1h`, `search_count_1h`, `cart_add_count_24h`, `view_count_1h`, `cart_count_1h`, `view_to_cart_rate_1h`.
- **Global Trending (Documented Approximation):** Online uses 13 fixed 5-minute buckets (`<= 65m` boundary overlap) while DuckDB/Gold use exact `[as_of - 3600s, as_of]`; parity reports both values and documents the bounded delta.
