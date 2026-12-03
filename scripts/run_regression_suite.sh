#!/usr/bin/env bash
set -euo pipefail

MIN_FREE_MB=4608
NET_NAME="polyglotclickstreamreal-timefeaturestore_clickstream-net"
STARTED_INFRA=0

cleanup() {
  if [ "$STARTED_INFRA" -eq 1 ]; then
    echo "[HARNESS] Dung tam mongodb & redis vua bat cho test..."
    docker compose stop mongodb redis >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# 1. Kiem tra an toan o dia & AppArmor
FREE_MB=$(df -Pk / | awk 'NR==2 {print int($4/1024)}')
if [ "$FREE_MB" -lt "$MIN_FREE_MB" ]; then
  echo "[FAIL] O dia / chi con ${FREE_MB} MiB (< ${MIN_FREE_MB} MiB)."
  exit 1
fi

# 2. Dam bao MongoDB & Redis san sang cho Java + CDC integration tests
if ! docker ps --format '{{.Names}}' | grep -q '^clickstream-mongodb$'; then
  echo "[HARNESS] Khoi dong tam mongodb & redis..."
  docker compose up -d mongodb redis
  STARTED_INFRA=1
  sleep 4
fi

echo "=== [1/5] Java Ingestion & Serving API (21+ tests) ==="
docker run --rm --network "$NET_NAME" \
  -v "$(pwd)/services/ingestion-serving-api:/app" -w /app \
  -v maven_repo_cache:/root/.m2 \
  -e TEST_MONGO_URI="mongodb://mongodb:27017/clickstream_test_db?replicaSet=rs0" \
  -e REDIS_HOST=redis -e REDIS_PORT=6379 \
  maven:3.9.9-eclipse-temurin-21-alpine mvn -B test

echo "=== [2/5] Python CDC Consumers (12+ tests) ==="
docker run --rm --network "$NET_NAME" \
  -v "$(pwd)/services/cdc-consumers:/app" -w /app \
  -e MONGO_URI="mongodb://mongodb:27017/clickstream_test_db?replicaSet=rs0" \
  -e REDIS_HOST=redis -e REDIS_PORT=6379 \
  --entrypoint pytest polyglot-cdc-consumers:latest -v /app/tests/

echo "=== [3/5] PySpark ETL (4+ tests) ==="
docker run --rm --entrypoint pytest -m 2048m --cpus 4.0 \
  -v "$(pwd)/pipelines/spark-etl:/app" -w /app \
  polyglot-spark-etl:latest -v tests/

echo "=== [4/5] DuckDB Analytics & Parity (3+ tests) ==="
docker run --rm --entrypoint pytest -m 512m \
  -v "$(pwd)/analytics/duckdb:/app" -w /app \
  polyglot-duckdb-analytics:latest -v tests/

echo "=== [5/5] Simulator (1+ tests) ==="
docker run --rm --entrypoint pytest -m 256m \
  -v "$(pwd)/tools/simulator:/app" -w /app \
  polyglot-simulator:latest -v tests/

echo "=== ALL REGRESSION SUITES PASSED ==="
