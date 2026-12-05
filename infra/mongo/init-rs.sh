#!/usr/bin/env bash
set -euo pipefail

MONGO_HOST="${MONGO_HOST:-mongodb}"
MONGO_PORT="${MONGO_PORT:-27017}"
MONGO_DB="${MONGO_DB:-clickstream_db}"
PING_TIMEOUT_SEC="${PING_TIMEOUT_SEC:-30}"
PRIMARY_TIMEOUT_SEC="${PRIMARY_TIMEOUT_SEC:-60}"

echo "[mongo-init] Waiting for MongoDB at ${MONGO_HOST}:${MONGO_PORT}..."
ping_ok=0
for ((i = 1; i <= PING_TIMEOUT_SEC; i++)); do
  if mongosh --host "${MONGO_HOST}" --port "${MONGO_PORT}" --quiet --eval "quit(db.adminCommand({ ping: 1 }).ok === 1 ? 0 : 1)" >/dev/null 2>&1; then
    ping_ok=1
    break
  fi
  sleep 1
done

if [[ "${ping_ok}" -ne 1 ]]; then
  echo "[mongo-init] ERROR: MongoDB did not respond to ping within ${PING_TIMEOUT_SEC}s." >&2
  exit 1
fi

echo "[mongo-init] Ensuring Replica Set rs0 is initiated and PRIMARY (timeout: ${PRIMARY_TIMEOUT_SEC}s)..."
mongosh --host "${MONGO_HOST}" --port "${MONGO_PORT}" --quiet --eval "
  const rsId = 'rs0';
  const targetHost = '${MONGO_HOST}:${MONGO_PORT}';
  let needsInitiate = false;

  try {
    const st = rs.status();
    if (st.ok === 1 && st.set === rsId) {
      print('[mongo-init] Replica set ' + rsId + ' already initiated.');
    } else {
      print('[mongo-init] Unexpected replica set status: ' + tojson(st));
      quit(1);
    }
  } catch (err) {
    if (err.code === 94 || err.codeName === 'NotYetInitialized') {
      needsInitiate = true;
    } else {
      print('[mongo-init] Failed checking rs.status(): ' + err);
      quit(1);
    }
  }

  if (needsInitiate) {
    print('[mongo-init] Initiating replica set ' + rsId + ' with member ' + targetHost + '...');
    const res = rs.initiate({
      _id: rsId,
      members: [{ _id: 0, host: targetHost }]
    });
    if (res.ok !== 1) {
      print('[mongo-init] rs.initiate() failed: ' + tojson(res));
      quit(1);
    }
  }

  const deadline = Date.now() + (${PRIMARY_TIMEOUT_SEC} * 1000);
  let ready = false;
  while (Date.now() < deadline) {
    try {
      const hello = db.hello();
      const st = rs.status();
      const oplog = db.getSiblingDB('local').getCollectionInfos({ name: 'oplog.rs' });
      const majority = db.getSiblingDB('admin').runCommand({
        find: 'system.version', filter: {}, limit: 1, maxTimeMS: 2000,
        readConcern: { level: 'majority' }
      });
      if (hello.isWritablePrimary === true && st.myState === 1 && oplog.length === 1 && majority.ok === 1) {
        ready = true;
        break;
      }
    } catch (e) {
      // Election in progress
    }
    sleep(2000);
  }

  if (!ready) {
    print('[mongo-init] ERROR: Timed out waiting for rs0 PRIMARY, oplog, and majority reads.');
    quit(1);
  }
  print('[mongo-init] Replica set ' + rsId + ' confirmed PRIMARY with majority reads.');
"

echo "[mongo-init] Running idempotent initialization script on database '${MONGO_DB}'..."
mongosh --host "${MONGO_HOST}" --port "${MONGO_PORT}" --quiet "${MONGO_DB}" /scripts/init-rs.js
echo "[mongo-init] Initialization completed successfully."
