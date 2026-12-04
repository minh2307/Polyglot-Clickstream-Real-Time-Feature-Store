#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

preflight() {
  if python3 benchmarks/streaming_preflight.py; then
    return
  else
    code=$?
    [[ "$code" == 2 ]] && exit 0
    exit "$code"
  fi
}
preflight

project="phase11-ci-$(id -u)-$$"
scratch=$(mktemp -d)
export BENCH_JAR="$scratch/api.jar"
compose=(docker compose --env-file /dev/null -p "$project" -f benchmarks/compose.core.yml
         -f benchmarks/streaming.compose.yml --profile streaming-v2)
cleanup() {
  status=$?
  if [[ "$status" != 0 ]]; then
    "${compose[@]}" logs --no-color >&2 || true
  fi
  "${compose[@]}" down --volumes --remove-orphans || true
  rm -r -- "$scratch"
}
trap cleanup EXIT
docker run --rm --pull never --entrypoint cat polyglot-clickstream-api:latest /app/app.jar > "$BENCH_JAR"
"${compose[@]}" pull redpanda streaming-redis
"${compose[@]}" build streaming-bridge
preflight
"${compose[@]}" up -d --pull never --wait mongodb redis streaming-redis redpanda
"${compose[@]}" run --rm --no-deps --pull never mongo-init
"${compose[@]}" up -d --pull never streaming-bridge streaming-worker ingestion-serving-api
"${compose[@]}" exec -T streaming-bridge python broker.py registry-test
target=$("${compose[@]}" port ingestion-serving-api 8080)
python3 services/streaming-v2/tests/container_smoke.py "http://$target" "${compose[@]}"
