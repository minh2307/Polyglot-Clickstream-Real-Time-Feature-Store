# Local Development Guide

## 1. Prerequisites

- Docker Engine / Docker Compose v2 (`docker compose version`)
- `curl`, `bash`, `python3` (for verification scripts)
- Disk: preserve 4608 MiB free on `/` and budget image/data growth before running jobs. For streaming, `python3 benchmarks/streaming_preflight.py` requires >20 GB free on each relevant filesystem and ≥8 GiB available RAM; `DEFERRED` means do not start the profile.
- Host resources: Minimum ~4 GiB free RAM when running `batch` (`spark-etl`, 2048 MiB) or `analytics` (`duckdb-analytics`, 1024 MiB) sequentially.

## 2. Environment Configuration

Copy `.env.example` to `.env` before starting containers:

```bash
cp -n .env.example .env
```

Important security & port defaults:
- `APP_SECURITY_API_KEY_ENABLED`: defaults to `false` for quick local integration if unset, or set `APP_SECURITY_API_KEY_ENABLED=true` with a non-blank `APP_SECURITY_API_KEY` (the API fails closed at startup if `api-key-enabled=true` and key is blank).
- `API_HOST_PORT`: defaults to `8080` on `127.0.0.1` in `.env.example` and `docker-compose.yml`. If host port `8080` is already occupied, override `API_HOST_PORT=8081` (or another free port) in `.env` before starting Compose.
- `APP_REDIS_ENABLED` & `APP_ABANDON_WORKER_ENABLED`: default to `false` so `--profile phase1` and `--profile phase2` (which do not start Redis) remain healthy. Set both to `true` in `.env` when running `--profile always-on` so Redis `/actuator/health` and `CartAbandonWorker` are active.

## 3. Building & Starting Services Safely

Validate all Compose profiles at any time:
```bash
docker compose --profile always-on --profile batch --profile analytics --profile tools --profile benchmark config --quiet
```

Start the operational Always-On stack:
```bash
APP_REDIS_ENABLED=true APP_ABANDON_WORKER_ENABLED=true \
  docker compose --profile always-on up -d --build
```

Verify infrastructure health:
```bash
curl -sf http://127.0.0.1:${API_HOST_PORT:-8080}/actuator/health
docker exec clickstream-mongodb mongosh --quiet --eval "rs.status().myState"   # Expect 1 (PRIMARY)
docker exec clickstream-redis redis-cli config get maxmemory-policy          # Expect noeviction
```

## 4. Sequential Analytics Execution Rules

**Never run `spark-etl` (`batch` profile) and `duckdb-analytics` (`analytics` profile) concurrently** on constrained (~15 GiB RAM) hosts:

```bash
# Step A: Process Bronze JSONL -> Silver Parquet -> Gold Parquet
docker compose --profile batch run --rm spark-etl --step all

# Step B: Query OLAP summaries and verify Redis vs Parquet parity
docker compose --profile analytics run --rm duckdb-analytics --mode summary --limit 10
```

## 5. Dual-Docker Host Awareness

If your Ubuntu workstation runs both `snap.docker.dockerd` (AppArmor `enforce`) and `/usr/bin/dockerd`, `docker stop` / `docker rm -f` on running containers may fail with `permission denied`. Prefer graceful shutdown mechanisms:
- Spring Boot API: `POST /actuator/shutdown` when enabled locally in isolated verification runs, or let containers exit via `--rm` after finite `--max-events` / `CDC_MAX_RUNTIME_SEC`.
- Integration tests: pass `TEST_MONGO_URI` and `REDIS_HOST` pointing to the running `clickstream-mongodb` & `clickstream-redis` containers instead of spawning throwaway Testcontainers daemons.

## V2 profiles

Use the [root quickstart](../README.md#safe-quickstart) for Iceberg, PIT, ML, observability, streaming and isolated chaos. Batch and analytics are explicit one-shot jobs; keep only one lake writer active. Current release acceptance and local headroom blockers are recorded in the [release audit](RELEASE-V2.0.0.md).
