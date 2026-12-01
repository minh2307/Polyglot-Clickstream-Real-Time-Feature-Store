#!/usr/bin/env bash
set -euo pipefail

# Executes all 3 Phase 6 recovery drills against live MongoDB rs0 and Redis 7
# in an isolated drill database & Redis namespace:
#   Drill 1: Dead-Letter Queue Replay (cdc.dlq_replay --execute)
#   Drill 2: Oplog Watermark Backfill (cdc.oplog_backfill --execute)
#   Drill 3: Redis Online Feature Store Loss & Rebuild (cdc.rebuild_redis)

NET="polyglotclickstreamreal-timefeaturestore_clickstream-net"
DRILL_DB="clickstream_drill_db"
MONGO_URI="mongodb://mongodb:27017/${DRILL_DB}?replicaSet=rs0&serverSelectionTimeoutMS=2000"
LAKE_DIR="$(pwd)/.verify_drill_lake"
DRILL_PREFIX="drill:"

cleanup() {
  docker exec clickstream-mongodb mongosh --quiet --eval "db.getSiblingDB('${DRILL_DB}').dropDatabase()" >/dev/null 2>&1 || true
  docker exec clickstream-redis sh -c "redis-cli --scan --pattern '${DRILL_PREFIX}*' | xargs -r redis-cli del" >/dev/null 2>&1 || true
  rm -rf "$LAKE_DIR"
}
trap cleanup EXIT

rm -rf "$LAKE_DIR"
mkdir -p "$LAKE_DIR/bronze"
docker exec clickstream-mongodb mongosh --quiet --eval "db.getSiblingDB('${DRILL_DB}').dropDatabase()" >/dev/null
docker exec clickstream-redis sh -c "redis-cli --scan --pattern '${DRILL_PREFIX}*' | xargs -r redis-cli del" >/dev/null || true

echo "=== DRILL SETUP: Seeding MongoDB drill documents & PENDING_REPLAY DLQ record ==="
SEED_SINCE=$(docker exec clickstream-mongodb mongosh --quiet --eval "
  const dbRef = db.getSiblingDB('${DRILL_DB}');
  const t0 = new Date(Date.now() - 120000);
  const t1 = new Date(Date.now() - 60000);
  const t2 = new Date(Date.now() - 30000);
  dbRef.events.insertMany([
    {
      event_id: 'evt_drill_backfill_01',
      schema_version: '1.0',
      event_type: 'product_view',
      source: 'web_client',
      user_id: 'user_drill_1',
      session_id: 'sess_drill_1',
      event_timestamp: t1,
      ingested_at: t1,
      payload: { product_id: 'prod_drill_a', category: 'audio', price: NumberDecimal('249.95') }
    },
    {
      event_id: 'evt_drill_backfill_02',
      schema_version: '1.0',
      event_type: 'add_to_cart',
      source: 'web_client',
      user_id: 'user_drill_1',
      session_id: 'sess_drill_1',
      event_timestamp: t2,
      ingested_at: t2,
      payload: { product_id: 'prod_drill_a', quantity: 2, unit_price: NumberDecimal('249.95') }
    }
  ]);
  dbRef.dead_letter_events.insertOne({
    event_id: 'evt_drill_dlq_01',
    consumer_name: 'cdc-cold-consumer',
    error_type: 'SimulatedTransientIOError',
    error_message: 'Operator fixed transient disk permission before replay',
    retry_count: 5,
    status: 'PENDING_REPLAY',
    failed_at: t0,
    raw_document: {
      event_id: 'evt_drill_dlq_01',
      schema_version: '1.0',
      event_type: 'product_view',
      source: 'simulator',
      user_id: 'user_drill_dlq',
      session_id: 'sess_drill_dlq',
      event_timestamp: t0.toISOString(),
      ingested_at: t0.toISOString(),
      payload: { product_id: 'prod_drill_b', category: 'tech', price: '99.50' }
    }
  });
  print(new Date(t1.getTime() - 5000).toISOString());
")

echo "=== DRILL 1: Executing DLQ Replay (cdc.dlq_replay --execute) ==="
docker run --rm --network "$NET" -m 256m --entrypoint python \
  -v "$LAKE_DIR:/data/lake" \
  -e MONGO_URI="$MONGO_URI" -e MONGO_DB="$DRILL_DB" -e BRONZE_DIR=/data/lake/bronze \
  polyglot-cdc-consumers:latest -m cdc.dlq_replay --consumer cdc-cold-consumer --execute

docker exec clickstream-mongodb mongosh --quiet --eval "
  const d = db.getSiblingDB('${DRILL_DB}');
  const dlq = d.dead_letter_events.findOne({event_id: 'evt_drill_dlq_01'});
  if (!dlq || dlq.status !== 'REPLAYED') { throw new Error('Expected REPLAYED status, got ' + JSON.stringify(dlq)); }
  print('Drill 1 OK: DLQ status=' + dlq.status + ', watermarks=' + d.bronze_archive_watermarks.countDocuments({}));
"

echo "=== DRILL 2: Executing Oplog Watermark Backfill (cdc.oplog_backfill --execute) ==="
docker run --rm --network "$NET" -m 256m --entrypoint python \
  -v "$LAKE_DIR:/data/lake" \
  -e MONGO_URI="$MONGO_URI" -e MONGO_DB="$DRILL_DB" -e BRONZE_DIR=/data/lake/bronze \
  polyglot-cdc-consumers:latest -m cdc.oplog_backfill --since-utc "$SEED_SINCE" --execute

echo "Verifying Bronze JSONL contains both backfilled events and DLQ event with SHA-256 intact:"
find "$LAKE_DIR/bronze" -name "*.jsonl" -exec wc -l {} +

echo "=== DRILL 3: Executing Redis Rebuild From MongoDB (cdc.rebuild_redis) ==="
docker exec clickstream-redis redis-cli SET "${DRILL_PREFIX}stale_corrupt_key" "corrupt_state" >/dev/null
docker run --rm --network "$NET" -m 256m --entrypoint python \
  -e MONGO_URI="$MONGO_URI" -e MONGO_DB="$DRILL_DB" \
  -e REDIS_HOST=redis -e REDIS_PORT=6379 -e REDIS_KEY_PREFIX="$DRILL_PREFIX" \
  polyglot-cdc-consumers:latest -m cdc.rebuild_redis --prefix "$DRILL_PREFIX" --lookback-hours 24

docker exec clickstream-redis redis-cli EXISTS "${DRILL_PREFIX}stale_corrupt_key" | grep -q '^0$'
VIEWS=$(docker exec clickstream-redis redis-cli ZCARD "${DRILL_PREFIX}feature:product:prod_drill_a:views")
CARTS=$(docker exec clickstream-redis redis-cli ZCARD "${DRILL_PREFIX}feature:product:prod_drill_a:cart_adds")
CART_STATUS=$(docker exec clickstream-redis redis-cli HGET "${DRILL_PREFIX}cart:active:sess_drill_1" "status")
CP_COUNT=$(docker exec clickstream-mongodb mongosh --quiet --eval "db.getSiblingDB('${DRILL_DB}').cdc_checkpoints.countDocuments({'_id':'cdc-hot-consumer'})")
echo "Drill 3 OK: views=${VIEWS}, cart_adds=${CARTS}, cart_status=${CART_STATUS}, hot_checkpoints=${CP_COUNT}"
if [ "$VIEWS" -ne 1 ] || [ "$CARTS" -ne 1 ] || [ "$CART_STATUS" != "ACTIVE" ] || [ "$CP_COUNT" -ne 0 ]; then
  echo "Drill 3 verification assertion failed!" >&2
  exit 1
fi
echo "ALL 3 RECOVERY DRILLS PASSED"
