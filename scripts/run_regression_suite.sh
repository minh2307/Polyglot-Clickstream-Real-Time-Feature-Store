#!/usr/bin/env bash
set -euo pipefail

MIN_FREE_MB=4608
cd "$(dirname "${BASH_SOURCE[0]}")/.."
PROJECT="phase7-regression-$(id -u)-$$"
NET_NAME="${PROJECT}_default"
compose=(docker compose --env-file /dev/null -p "$PROJECT" -f benchmarks/compose.core.yml)

FREE_MB=$(df -Pk / | awk 'NR==2 {print int($4/1024)}')
if [ "$FREE_MB" -lt "$MIN_FREE_MB" ]; then
  echo "[FAIL] O dia / chi con ${FREE_MB} MiB (< ${MIN_FREE_MB} MiB)."
  exit 1
fi

MAVEN_LOG=$(mktemp)
mkdir -p benchmarks/raw
PHASE8_FIXTURE=$(mktemp -d "$(pwd)/benchmarks/raw/phase8-ci.XXXXXX")

cleanup() {
  rm -f "$MAVEN_LOG"
  rm -rf -- "$PHASE8_FIXTURE"
  "${compose[@]}" down --volumes --remove-orphans >/dev/null
}
trap cleanup EXIT
"${compose[@]}" up -d --pull never --wait mongodb redis
"${compose[@]}" run --rm --no-deps --pull never mongo-init

echo "=== [1/5] Java Ingestion & Serving API (21+ tests) ==="
for attempt in 1 2 3 4; do
  if docker run --rm --network "$NET_NAME" \
    -v "$(pwd)/services/ingestion-serving-api:/app" -w /app \
    -v maven_repo_cache:/root/.m2 \
    -e TEST_MONGO_URI="mongodb://mongodb:27017/clickstream_test_db?replicaSet=rs0" \
    -e REDIS_HOST=redis -e REDIS_PORT=6379 \
    maven:3.9.9-eclipse-temurin-21-alpine mvn -B -U test 2>&1 | tee "$MAVEN_LOG"; then
    break
  else
    statuses=("${PIPESTATUS[@]}")
    if [ "${statuses[1]}" -ne 0 ]; then
      exit "${statuses[1]}"
    fi
    if [ "$attempt" -eq 4 ] || ! grep -Eq 'Could not transfer artifact.*(status code: 429|Too Many Requests)' "$MAVEN_LOG"; then
      exit "${statuses[0]}"
    fi
    delay=$((15 * 2 ** (attempt - 1)))
    echo "[HARNESS] Maven Central HTTP 429; retry $attempt/3 in ${delay}s."
    sleep "$delay"
  fi
done

echo "=== [2/5] Python CDC Consumers (12+ tests) ==="
docker run --rm --network "$NET_NAME" \
  -v "$(pwd)/services/cdc-consumers:/app" -w /app \
  -e MONGO_URI="mongodb://mongodb:27017/clickstream_test_db?replicaSet=rs0" \
  -e REDIS_HOST=redis -e REDIS_PORT=6379 \
  --entrypoint pytest polyglot-cdc-consumers:latest -v /app/tests/

"${compose[@]}" down --volumes --remove-orphans

echo "=== [3/5] PySpark ETL (4+ tests) ==="
# A fresh JVM per test file releases Spark's local copies of the offline JAR.
for suite in pipelines/spark-etl/tests/test_*.py; do
  docker run --rm --pull never --network none --entrypoint pytest -m 2048m --cpus 4.0 \
    --user "$(id -u):$(id -g)" -e PHASE8_FIXTURE_LAKE=/data/lake \
    --tmpfs /tmp:rw,exec,size=384m \
    -v "$PHASE8_FIXTURE:/data/lake" -v "$(pwd)/pipelines/spark-etl:/app:ro" \
    polyglot-spark-etl:latest -v -p no:cacheprovider "tests/${suite##*/}"
done

echo "=== [4/5] DuckDB Analytics & Parity (3+ tests) ==="
docker run --rm --entrypoint pytest -m 512m \
  -v "$(pwd)/analytics/duckdb:/app" -w /app \
  polyglot-duckdb-analytics:latest -v tests/

echo "=== Phase 8 Spark/DuckDB offline snapshot parity ==="
docker run --rm --pull never --network none --entrypoint pytest -m 1024m --cpus 2.0 \
  --user "$(id -u):$(id -g)" -v "$PHASE8_FIXTURE:/data/lake:ro" \
  -v "$(pwd)/analytics/duckdb:/app:ro" \
  polyglot-duckdb-analytics:latest -v -p no:cacheprovider tests/phase8_snapshots.py

echo "=== [5/5] Simulator (1+ tests) ==="
docker run --rm --entrypoint pytest -m 256m \
  -v "$(pwd)/tools/simulator:/app" -w /app \
  polyglot-simulator:latest -v tests/

echo "=== Phase 9 offline training, scoring and search recovery ==="
"${compose[@]}" up -d --pull never --wait redis
docker run --rm --pull never --network none --entrypoint python -m 256m --cpus 1.0 \
  polyglot-ml-inference:latest -c 'import importlib.util; assert importlib.util.find_spec("lightgbm") is None'
docker run --rm --pull never --network "$NET_NAME" --entrypoint pytest -m 512m --cpus 2.0 \
  -v "$(pwd)/services/ml-inference/src:/app/src:ro" -v "$(pwd)/services/ml-inference/tests:/app/tests:ro" \
  -e SEARCH_REDIS_URL=redis://redis:6379/9 polyglot-ml-training:latest -v -p no:cacheprovider tests/

echo "=== Benchmark harness tests ==="
python3 -m unittest discover -s benchmarks/tests -v

if [ "${RUN_PHASE10_CHAOS:-0}" = "1" ]; then
  "${compose[@]}" down --volumes --remove-orphans
  phase10_evidence=$(mktemp -d "$(pwd)/benchmarks/raw/phase10-ci.XXXXXX")
  scripts/chaos_verify.sh --project "phase10-chaos-ci-$$" --fixture benchmarks/fixtures/phase10 \
    --out "$phase10_evidence/chaos.json"
  scripts/chaos_verify.sh --project "phase10-chaos-ci-$$" --fixture benchmarks/fixtures/phase10 \
    --out "$phase10_evidence/chaos.json" --execute
fi

echo "=== ALL REGRESSION SUITES PASSED ==="
