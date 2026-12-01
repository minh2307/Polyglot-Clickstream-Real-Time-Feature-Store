#!/usr/bin/env bash
set -euo pipefail

API_HOST_PORT="${API_HOST_PORT:-8080}"
BASE_URL="http://127.0.0.1:${API_HOST_PORT}"
MONGO_DB="${MONGO_DB:-clickstream_db}"
SKIP_LIFECYCLE="${SKIP_LIFECYCLE:-false}"

echo "[smoke-phase1] 1. Starting phase1 profile (API_HOST_PORT=${API_HOST_PORT})..."
docker compose --profile phase1 up -d --build

echo "[smoke-phase1] 2. Waiting for API /actuator/health == UP..."
healthy=0
for i in $(seq 1 30); do
  code=$(curl -s -o /tmp/smoke_health.json -w "%{http_code}" "${BASE_URL}/actuator/health" || echo "000")
  if [[ "${code}" == "200" ]] && grep -q '"status":"UP"' /tmp/smoke_health.json; then
    healthy=1
    break
  fi
  sleep 2
done
if [[ "${healthy}" -ne 1 ]]; then
  echo "[smoke-phase1] ERROR: API did not become healthy in time." >&2
  exit 1
fi

echo "[smoke-phase1] 3. Verifying Replica Set PRIMARY & 127.0.0.1 binding..."
docker exec clickstream-mongodb mongosh --quiet --eval "
  const st = rs.status();
  if (st.ok !== 1 || st.set !== 'rs0' || st.members[0].stateStr !== 'PRIMARY') {
    throw new Error('Replica Set not PRIMARY: ' + tojson(st));
  }
  print('[smoke-phase1] MongoDB rs0 PRIMARY confirmed.');
"
docker inspect -f '{{json .HostConfig.PortBindings}}' clickstream-mongodb | grep -q '"HostIp":"127.0.0.1"'
docker inspect -f '{{json .HostConfig.PortBindings}}' clickstream-api | grep -q '"HostIp":"127.0.0.1"'
docker compose --profile phase1 run --rm --no-deps mongo-init

RUN_TAG="$(date +%s)"
EVT_ID="evt_smoke_${RUN_TAG}_1"
TS_NOW="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo "[smoke-phase1] 4. Testing single event ingestion (202 ACCEPTED) & duplicate (200 DUPLICATE_IGNORED)..."
SINGLE_JSON=$(cat <<EOF
{
  "event_id": "${EVT_ID}",
  "schema_version": "1.0",
  "event_type": "product_view",
  "source": "web_client",
  "user_id": "user_smoke_${RUN_TAG}",
  "session_id": "sess_smoke_${RUN_TAG}",
  "event_timestamp": "${TS_NOW}",
  "payload": { "product_id": "laptop_001", "category": "Laptop", "price": 18500000.00 },
  "context": { "page_path": "/products/laptop_001?token=should_strip" }
}
EOF
)
code1=$(curl -s -o /tmp/smoke_s1.json -w "%{http_code}" -H "Content-Type: application/json" -d "${SINGLE_JSON}" "${BASE_URL}/api/v1/events")
[[ "${code1}" == "202" ]] || { echo "Expected 202, got ${code1}: $(cat /tmp/smoke_s1.json)"; exit 1; }

code2=$(curl -s -o /tmp/smoke_s2.json -w "%{http_code}" -H "Content-Type: application/json" -d "${SINGLE_JSON}" "${BASE_URL}/api/v1/events")
[[ "${code2}" == "200" ]] || { echo "Expected 200, got ${code2}: $(cat /tmp/smoke_s2.json)"; exit 1; }
grep -q "DUPLICATE_IGNORED" /tmp/smoke_s2.json

echo "[smoke-phase1] 5. Testing mixed batch ingestion (202 ACCEPTED)..."
BATCH_JSON=$(cat <<EOF
{
  "events": [
    {
      "event_id": "evt_smoke_${RUN_TAG}_b1",
      "schema_version": "1.0",
      "event_type": "add_to_cart",
      "source": "web_client",
      "user_id": "user_smoke_${RUN_TAG}",
      "session_id": "sess_smoke_${RUN_TAG}",
      "event_timestamp": "${TS_NOW}",
      "payload": { "product_id": "laptop_001", "quantity": 1, "unit_price": 18500000.00 }
    },
    {
      "event_id": "${EVT_ID}",
      "schema_version": "1.0",
      "event_type": "product_view",
      "source": "web_client",
      "user_id": "user_smoke_${RUN_TAG}",
      "session_id": "sess_smoke_${RUN_TAG}",
      "event_timestamp": "${TS_NOW}",
      "payload": { "product_id": "laptop_001", "category": "Laptop", "price": 18500000.00 }
    },
    {
      "event_id": "evt_smoke_${RUN_TAG}_bad",
      "schema_version": "1.0",
      "event_type": "cart_abandon",
      "source": "web_client",
      "user_id": "user_smoke_${RUN_TAG}",
      "session_id": "sess_smoke_${RUN_TAG}",
      "event_timestamp": "${TS_NOW}",
      "payload": { "item_count": 1 }
    }
  ]
}
EOF
)
code_batch=$(curl -s -o /tmp/smoke_batch.json -w "%{http_code}" -H "Content-Type: application/json" -d "${BATCH_JSON}" "${BASE_URL}/api/v1/events/batch")
[[ "${code_batch}" == "202" ]] || { echo "Expected 202 batch, got ${code_batch}: $(cat /tmp/smoke_batch.json)"; exit 1; }
grep -q '"accepted_count":1' /tmp/smoke_batch.json
grep -q '"duplicate_count":1' /tmp/smoke_batch.json
grep -q '"rejected_count":1' /tmp/smoke_batch.json

echo "[smoke-phase1] 6. Testing > 2 MiB payload rejection (413 Payload Too Large)..."
python3 -c "import json; print(json.dumps({'event_id':'evt_smoke_big_1','schema_version':'1.0','event_type':'search_query','source':'web_client','user_id':'u','session_id':'s','event_timestamp':'${TS_NOW}','payload':{'keyword':'a'*2200000,'result_count':0}}))" > /tmp/smoke_big.json
code_413=$(curl -s -o /tmp/smoke_413.json -w "%{http_code}" -H "Content-Type: application/json" --data-binary @/tmp/smoke_big.json "${BASE_URL}/api/v1/events")
rm -f /tmp/smoke_big.json
[[ "${code_413}" == "413" ]] || { echo "Expected 413, got ${code_413}: $(cat /tmp/smoke_413.json)"; exit 1; }

echo "[smoke-phase1] 7. Verifying MongoDB Decimal128, stripped page_path, and absent expires_at..."
docker exec clickstream-mongodb mongosh --quiet "${MONGO_DB}" --eval "
  const doc = db.events.findOne({ event_id: '${EVT_ID}' });
  if (!doc) throw new Error('Event not found in MongoDB');
  if (doc.expires_at !== undefined) throw new Error('expires_at must not be set at ingestion');
  if (doc.context.page_path !== '/products/laptop_001') throw new Error('page_path not sanitized: ' + doc.context.page_path);
  if (!(doc.payload.price instanceof NumberDecimal)) throw new Error('price is not Decimal128');
  print('[smoke-phase1] MongoDB document verified successfully.');
"

if [[ "${SKIP_LIFECYCLE}" != "true" ]]; then
  echo "[smoke-phase1] 8. Testing persistence across restart and --force-recreate mongodb (retaining volumes)..."
  docker compose --profile phase1 restart mongodb
  docker compose --profile phase1 up -d --force-recreate mongodb

  for i in $(seq 1 30); do
    code=$(curl -s -o /dev/null -w "%{http_code}" "${BASE_URL}/actuator/health" || echo "000")
    if [[ "${code}" == "200" ]]; then break; fi
    sleep 2
  done

  docker exec clickstream-mongodb mongosh --quiet "${MONGO_DB}" --eval "
    const st = rs.status();
    if (st.members[0].stateStr !== 'PRIMARY') throw new Error('MongoDB not PRIMARY after recreate');
    const doc = db.events.findOne({ event_id: '${EVT_ID}' });
    if (!doc) throw new Error('Persisted event lost after recreate');
    const ttlIdx = db.events.getIndexes().find(i => i.name === 'ttl_events_expires_at');
    if (!ttlIdx || !ttlIdx.partialFilterExpression) throw new Error('TTL partialFilterExpression missing after recreate');
    try {
      db.events.insertOne({ event_id: 'evt_bad_recreate_1', schema_version: '1.0', event_type: 'product_view', source: 'web_client', user_id: 'u', session_id: 's', event_timestamp: new Date(), ingested_at: new Date(), payload: { product_id: 'p', category: 'c', price: 10.5 } });
      throw new Error('Schema validator did not reject double price after recreate');
    } catch (e) {
      if (e.message.includes('did not reject')) throw e;
    }
    print('[smoke-phase1] Persistence, indexes, validator, and PRIMARY verified after restart & force-recreate.');
  "

  POST_RECREATE_CODE=$(curl -s -o /tmp/smoke_post_recreate.json -w "%{http_code}" -H "Content-Type: application/json" -d "{\"event_id\":\"evt_smoke_${RUN_TAG}_after_recreate\",\"schema_version\":\"1.0\",\"event_type\":\"search_query\",\"source\":\"web_client\",\"user_id\":\"user_smoke_${RUN_TAG}\",\"session_id\":\"sess_smoke_${RUN_TAG}\",\"event_timestamp\":\"${TS_NOW}\",\"payload\":{\"keyword\":\"after recreate\",\"result_count\":2}}" "${BASE_URL}/api/v1/events")
  [[ "${POST_RECREATE_CODE}" == "202" ]] || { echo "Expected 202 after recreate, got ${POST_RECREATE_CODE}"; exit 1; }
else
  echo "[smoke-phase1] 8. SKIP_LIFECYCLE=true set; skipped container restart/force-recreate."
fi

echo "[smoke-phase1] ALL CHECKS PASSED."
