#!/usr/bin/env bash
set -euo pipefail

# Runs real k6 ingestion + online serving load benchmark against an isolated ephemeral stack
# backed by live clickstream-mongodb (rs0), clickstream-redis, and active CDC consumers.

NET="polyglotclickstreamreal-timefeaturestore_clickstream-net"
BENCH_DB="clickstream_k6_bench"
MONGO_URI="mongodb://mongodb:27017/${BENCH_DB}?replicaSet=rs0&serverSelectionTimeoutMS=2000"
LAKE_DIR="$(pwd)/.verify_k6_lake"
SUMMARY_DIR="$(pwd)/.verify_k6_summary"
VUS="${K6_VUS:-8}"
BATCH_VUS="${K6_BATCH_VUS:-2}"
DURATION="${K6_DURATION:-20s}"

cleanup() {
  curl -sf -X POST http://127.0.0.1:8082/actuator/shutdown >/dev/null 2>&1 || true
  sleep 2
  docker exec clickstream-mongodb mongosh --quiet --eval "db.getSiblingDB('${BENCH_DB}').dropDatabase()" >/dev/null 2>&1 || true
  docker exec clickstream-redis sh -c "redis-cli --scan --pattern 'k6:*' | xargs -r redis-cli del" >/dev/null 2>&1 || true
  rm -rf "$LAKE_DIR" "$SUMMARY_DIR"
}
trap cleanup EXIT

rm -rf "$LAKE_DIR" "$SUMMARY_DIR"
mkdir -p "$LAKE_DIR/bronze" "$SUMMARY_DIR"
chmod 777 "$SUMMARY_DIR"

docker exec clickstream-mongodb mongosh --quiet --eval "db.getSiblingDB('${BENCH_DB}').dropDatabase()" >/dev/null
docker exec clickstream-redis sh -c "redis-cli --scan --pattern 'k6:*' | xargs -r redis-cli del" >/dev/null || true

docker run --rm -d --name k6-bench-api --network "$NET" -p 127.0.0.1:8082:8080 -m 768m --cpus 2.0 \
  -e MONGO_URI="$MONGO_URI" -e SPRING_DATA_MONGODB_URI="$MONGO_URI" \
  -e REDIS_HOST=redis -e REDIS_PORT=6379 -e REDIS_KEY_PREFIX=k6: -e APP_REDIS_KEY_PREFIX=k6: \
  -e APP_SECURITY_API_KEY_ENABLED=false \
  -e APP_ABANDON_WORKER_ENABLED=false \
  -e MANAGEMENT_ENDPOINT_SHUTDOWN_ACCESS=UNRESTRICTED \
  -e MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,info,metrics,prometheus,shutdown \
  polyglot-clickstream-api:latest >/dev/null

for _ in $(seq 1 40); do
  if curl -sf http://127.0.0.1:8082/actuator/health | grep -q '"status":"UP"'; then
    break
  fi
  sleep 1
done
curl -sf http://127.0.0.1:8082/actuator/health | grep -q '"status":"UP"'

echo "=== Running Synthetic Simulator Warm-up (20 sessions) ==="
docker run --rm --network "$NET" -m 256m --cpus 1.0 \
  polyglot-simulator:latest --sessions 20 --users 10 --api-base-url http://k6-bench-api:8080

docker run --rm --name k6-bench-cold --network "$NET" -m 256m --cpus 1.0 \
  -v "$LAKE_DIR:/data/lake" \
  -e MONGO_URI="$MONGO_URI" -e MONGO_DB="$BENCH_DB" \
  -e CDC_MAX_RUNTIME_SEC=55 -e CDC_IDLE_EXIT_SEC=6 -e COLD_FLUSH_INTERVAL_SEC=2 \
  polyglot-cdc-consumers:latest >"$SUMMARY_DIR/cold.log" 2>&1 &
COLD_PID=$!

docker run --rm --name k6-bench-hot --network "$NET" -m 256m --cpus 1.0 \
  --entrypoint python \
  -e MONGO_URI="$MONGO_URI" -e MONGO_DB="$BENCH_DB" \
  -e REDIS_HOST=redis -e REDIS_PORT=6379 -e REDIS_KEY_PREFIX=k6: \
  -e CDC_MAX_RUNTIME_SEC=55 -e CDC_IDLE_EXIT_SEC=6 \
  polyglot-cdc-consumers:latest -m cdc.hot_consumer >"$SUMMARY_DIR/hot.log" 2>&1 &
HOT_PID=$!

echo "=== Running k6 Load Test (VUS=$VUS, BATCH_VUS=$BATCH_VUS, DURATION=$DURATION) ==="
docker run --rm --name k6-runner --network "$NET" -m 256m --cpus 1.0 \
  -v "$(pwd)/benchmarks/k6:/scripts:ro" \
  -v "$SUMMARY_DIR:/summary" \
  -e API_BASE_URL=http://k6-bench-api:8080 \
  -e VUS="$VUS" -e BATCH_VUS="$BATCH_VUS" -e DURATION="$DURATION" \
  grafana/k6:latest run --summary-trend-stats="avg,min,med,p(90),p(95),p(99),max" --summary-export /summary/k6_summary.json /scripts/ingestion_and_serving.js &
K6_PID=$!

sleep 10
echo "=== Mid-Run Container Resource Usage (docker stats --no-stream) ==="
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}" \
  clickstream-mongodb clickstream-redis k6-bench-api k6-bench-hot k6-bench-cold k6-runner

wait "$K6_PID"
echo "=== Waiting for CDC Consumers to finish flushing ==="
wait "$COLD_PID" || true
wait "$HOT_PID" || true

echo "=== CDC Consumer Exit Summaries ==="
tail -n 3 "$SUMMARY_DIR/cold.log" "$SUMMARY_DIR/hot.log"
echo "=== MongoDB & Prometheus Ingestion Summary ==="
docker exec clickstream-mongodb mongosh --quiet --eval "print('k6_events_persisted=' + db.getSiblingDB('${BENCH_DB}').events.countDocuments({}))"
curl -sf http://127.0.0.1:8082/actuator/prometheus | grep -E '^ingestion_(events_total|latency_ms_seconds_)' | head -n 20 || true
echo "=== k6 Summary JSON Metrics ==="
cat "$SUMMARY_DIR/k6_summary.json"
