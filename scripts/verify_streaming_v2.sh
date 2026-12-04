#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

step() { echo "[PHASE11-CI] $*"; }
trap 'code=$?; echo "[PHASE11-CI] FAILED exit=$code line=$LINENO: $BASH_COMMAND" >&2' ERR

preflight() {
  step "Checking disk and RAM headroom"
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
step "Project: $project"
scratch=$(mktemp -d)
export BENCH_JAR="$scratch/api.jar"
compose=(docker compose --env-file /dev/null -p "$project" -f benchmarks/compose.core.yml
         -f benchmarks/streaming.compose.yml --profile streaming-v2)
cleanup() {
  status=$?
  if [[ "$status" != 0 ]]; then
    step "Failure diagnostics (test traceback above)" >&2
    "${compose[@]}" ps -a >&2 || true
    "${compose[@]}" logs --no-color --tail 80 redpanda streaming-redis streaming-bridge streaming-worker >&2 || true
  fi
  step "Tearing down $project (exit=$status)"
  "${compose[@]}" down --volumes --remove-orphans || true
  rm -r -- "$scratch"
  exit "$status"
}
trap cleanup EXIT
step "Extracting API artifact"
docker run --rm --pull never --entrypoint cat polyglot-clickstream-api:latest /app/app.jar > "$BENCH_JAR"
step "Preparing streaming images"
"${compose[@]}" pull redpanda streaming-redis
"${compose[@]}" build streaming-bridge
preflight
step "Waiting for Mongo ping, Redis PING, and Redpanda Kafka"
"${compose[@]}" up -d --pull never --wait --wait-timeout 120 mongodb redis streaming-redis redpanda
step "Initializing rs0 and waiting for PRIMARY, oplog, majority, and schema"
"${compose[@]}" up --no-deps --pull never --exit-code-from mongo-init mongo-init
step "Probing Kafka, Schema Registry, and streaming Redis from the Compose network"
"${compose[@]}" run --rm --no-deps --pull never streaming-bridge python readiness.py
step "Starting bridge, worker, and API"
"${compose[@]}" up -d --pull never --wait --wait-timeout 150 streaming-bridge streaming-worker ingestion-serving-api
step "Checking Schema Registry compatibility"
"${compose[@]}" exec -T streaming-bridge python broker.py registry-test
target=$("${compose[@]}" port ingestion-serving-api 8080)
step "Running host smoke test through http://$target; storage probes use compose exec"
python3 -u services/streaming-v2/tests/container_smoke.py "http://$target" "${compose[@]}"
step "Integration smoke PASS"
