#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

MIN_FREE_MB="${MIN_FREE_MB:-4608}"
LAKE_DIR="${LAKE_DIR:-./data/lake}"
ML_ARTIFACT_DIR="${ML_ARTIFACT_DIR:-./data/ml}"
ML_MODEL_DIR="${ML_MODEL_DIR:-${ML_ARTIFACT_DIR}/model}"
MONGO_DB="${MONGO_DB:-clickstream_db}"

log() {
  echo "[pipeline] $*"
}

fail() {
  echo "[pipeline] ERROR: $*" >&2
  exit 1
}

check_disk_headroom() {
  local free_mb
  free_mb="$(df -Pk / | awk 'NR==2 {print int($4/1024)}')"
  if [[ "$free_mb" -lt "$MIN_FREE_MB" ]]; then
    fail "Insufficient disk space on /: ${free_mb} MiB available (< ${MIN_FREE_MB} MiB required)."
  fi
}

usage() {
  cat <<'EOF'
Usage: scripts/pipeline.sh <command> [options]

Commands:
  up                Start core always-on stack (MongoDB rs0, Redis, API, Cold/Hot CDC)
  down              Stop core always-on stack while preserving volumes
  offline [opts]    Run sequential Spark Iceberg -> DuckDB PIT -> ML train -> ML inference
  dlq-check [opts]  Inspect MongoDB CDC dead_letter_events and Spark Iceberg quarantine
  test [group]      Delegate to scripts/run_regression_suite.sh [all|online|lake|ml]

Offline options:
  --anchors <file>        Anchor file inside ML_ARTIFACT_DIR (default: anchors.jsonl)
  --label-through <utc>   Required observed-label cutoff (or set LABEL_THROUGH)
  --model-version <ver>   Model version tag (default: model-v<gen>-<utc_ts>)

DLQ check options:
  --lake-dir <dir>        Override LAKE_DIR (default: ./data/lake)
  --skip-mongo            Skip MongoDB container query (inspect lake quarantine only)
EOF
}

cmd_up() {
  check_disk_headroom
  if [[ ! -f .env && -f .env.example ]]; then
    cp -n .env.example .env
    log "Created .env from .env.example"
  fi
  log "Starting core always-on stack..."
  APP_REDIS_ENABLED=true \
  APP_ABANDON_WORKER_ENABLED=true \
    docker compose --profile always-on up -d --build
  log "Core stack started. Health check: curl -fsS http://127.0.0.1:${API_HOST_PORT:-8080}/actuator/health"
}

cmd_down() {
  log "Stopping core always-on stack (preserving volumes)..."
  docker compose --profile always-on down
}

validate_generation_snapshot() {
  local lake_dir="$1"
  python3 - "$lake_dir" <<'PY'
import json
import sys
from pathlib import Path

lake_dir = Path(sys.argv[1])
root = lake_dir / "iceberg"
gen_path = root / "generation.json"
if not gen_path.is_file():
    print(f"Missing Iceberg publication manifest: {gen_path}", file=sys.stderr)
    sys.exit(1)

try:
    manifest = json.loads(gen_path.read_text(encoding="utf-8"))
except (OSError, ValueError) as exc:
    print(f"Invalid JSON in {gen_path}: {exc}", file=sys.stderr)
    sys.exit(1)

gen = manifest.get("generation")
if type(gen) is not int or gen <= 0:
    print(f"Invalid generation number in {gen_path}: {gen!r}", file=sys.stderr)
    sys.exit(1)

events_table = (manifest.get("tables") or {}).get("events") or {}
snapshot_id = events_table.get("snapshot_id")
metadata_rel = events_table.get("metadata_path")
if type(snapshot_id) is not int or snapshot_id <= 0:
    print(f"Missing or invalid events snapshot_id in {gen_path}: {snapshot_id!r}", file=sys.stderr)
    sys.exit(1)
if not isinstance(metadata_rel, str) or not (root / metadata_rel).is_file():
    print(f"Missing Iceberg events metadata file: {root / str(metadata_rel)}", file=sys.stderr)
    sys.exit(1)

print(f"{gen}\t{snapshot_id}")
PY
}

verify_pit_manifest() {
  local pit_path="$1"
  local expected_snapshot="$2"
  python3 - "$pit_path" "$expected_snapshot" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

pit_path = Path(sys.argv[1])
expected_snapshot = int(sys.argv[2])
manifest_path = pit_path.with_name(pit_path.name + ".manifest.json")

if not pit_path.is_file():
    print(f"Missing PIT dataset output: {pit_path}", file=sys.stderr)
    sys.exit(1)
if not manifest_path.is_file():
    print(f"Missing PIT dataset manifest: {manifest_path}", file=sys.stderr)
    sys.exit(1)

manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
if manifest.get("snapshot_id") != expected_snapshot:
    print(
        f"PIT manifest snapshot_id mismatch: got {manifest.get('snapshot_id')!r}, expected {expected_snapshot}",
        file=sys.stderr,
    )
    sys.exit(1)

expected_sha = manifest.get("dataset_sha256")
actual_sha = hashlib.sha256(pit_path.read_bytes()).hexdigest()
if not isinstance(expected_sha, str) or expected_sha != actual_sha:
    print(
        f"PIT dataset SHA-256 verification failed: manifest={expected_sha!r}, actual={actual_sha}",
        file=sys.stderr,
    )
    sys.exit(1)

print(actual_sha)
PY
}

verify_and_stage_model_bundle() {
  local candidate_dir="$1"
  local live_dir="$2"
  local expected_snapshot="$3"
  local expected_dataset_sha="$4"
  python3 - "$candidate_dir" "$live_dir" "$expected_snapshot" "$expected_dataset_sha" <<'PY'
import hashlib
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

candidate = Path(sys.argv[1])
live = Path(sys.argv[2])
expected_snapshot = int(sys.argv[3])
expected_dataset_sha = sys.argv[4]

manifest_path = candidate / "manifest.json"
onnx_path = candidate / "model.onnx"
if not manifest_path.is_file() or not onnx_path.is_file():
    print(f"Incomplete ONNX model bundle at {candidate}", file=sys.stderr)
    sys.exit(1)

manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
if manifest.get("snapshot_id") != expected_snapshot:
    print(f"Model manifest snapshot_id mismatch: {manifest.get('snapshot_id')!r}", file=sys.stderr)
    sys.exit(1)
if manifest.get("dataset_sha256") != expected_dataset_sha:
    print(f"Model manifest dataset_sha256 mismatch: {manifest.get('dataset_sha256')!r}", file=sys.stderr)
    sys.exit(1)
actual_model_sha = hashlib.sha256(onnx_path.read_bytes()).hexdigest()
if manifest.get("sha256") != actual_model_sha:
    print(f"ONNX binary SHA-256 mismatch: manifest={manifest.get('sha256')!r}, actual={actual_model_sha}", file=sys.stderr)
    sys.exit(1)

live.parent.mkdir(parents=True, exist_ok=True)
staging = Path(tempfile.mkdtemp(prefix=".model-stage-", dir=live.parent))
backup = None
try:
    for item in ("model.onnx", "manifest.json"):
        shutil.copy2(candidate / item, staging / item)
    if live.exists():
        backup = Path(tempfile.mkdtemp(prefix=".model-backup-", dir=live.parent))
        backup.rmdir()
        os.replace(live, backup)
    os.replace(staging, live)
    if backup is not None and backup.exists():
        shutil.rmtree(backup)
except Exception:
    if backup is not None and backup.exists() and not live.exists():
        os.replace(backup, live)
    if staging.exists():
        shutil.rmtree(staging, ignore_errors=True)
    raise
PY
}

cmd_offline() {
  local anchors_name="${ML_ANCHORS_NAME:-anchors.jsonl}"
  local label_through="${LABEL_THROUGH:-}"
  local model_version="${MODEL_VERSION:-}"

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --anchors)
        anchors_name="$2"
        shift 2
        ;;
      --label-through)
        label_through="$2"
        shift 2
        ;;
      --model-version)
        model_version="$2"
        shift 2
        ;;
      *)
        fail "Unknown option for offline: $1"
        ;;
    esac
  done

  [[ -n "$label_through" ]] || fail "Training requires --label-through <utc> or LABEL_THROUGH with an observed-label cutoff."
  anchors_name="${anchors_name#/artifacts/}"
  local host_anchors="${ML_ARTIFACT_DIR}/${anchors_name}"
  if [[ ! -f "$host_anchors" ]]; then
    fail "Anchors file not found at ${host_anchors}. Prepare anchors.jsonl (or pass --anchors <filename>) under ${ML_ARTIFACT_DIR}."
  fi

  check_disk_headroom
  mkdir -p "$LAKE_DIR" "$ML_ARTIFACT_DIR"

  log "[1/5] Running Spark Iceberg ETL (Bronze -> Silver -> Gold)..."
  flock -n /tmp/clickstream-spark-etl.lock docker compose --profile batch run --rm spark-etl --storage iceberg --step all

  log "[2/5] Reading and validating committed Iceberg snapshot_id from ${LAKE_DIR}/iceberg/generation.json..."
  local gen_meta generation_num snapshot_id
  gen_meta="$(validate_generation_snapshot "$LAKE_DIR")"
  generation_num="${gen_meta%%$'\t'*}"
  snapshot_id="${gen_meta#*$'\t'}"
  log "Verified Iceberg generation=${generation_num}, events snapshot_id=${snapshot_id}"

  local pit_name="pit.jsonl"
  local host_pit="${ML_ARTIFACT_DIR}/${pit_name}"
  log "[3/5] Running DuckDB PIT dataset builder pinned to snapshot_id=${snapshot_id}..."
  local duckdb_args=(
    --storage iceberg
    --mode pit-dataset
    --snapshot-id "$snapshot_id"
    --anchors "/artifacts/${anchors_name}"
    --output "/artifacts/${pit_name}"
  )
  if [[ -n "$label_through" ]]; then
    duckdb_args+=(--label-through "$label_through")
  fi
  docker compose --profile analytics run --rm duckdb-analytics "${duckdb_args[@]}"

  log "[4/5] Verifying PIT dataset_sha256 and training LightGBM -> ONNX bundle..."
  local dataset_sha256
  dataset_sha256="$(verify_pit_manifest "$host_pit" "$snapshot_id")"
  log "Verified PIT dataset_sha256=${dataset_sha256}"

  if [[ -z "$model_version" ]]; then
    model_version="model-v${generation_num}-$(date -u +%Y%m%d%H%M%S)"
  fi
  local host_model_candidate="${ML_ARTIFACT_DIR}/models/${model_version}"
  docker compose --profile ml run --rm ml-training \
    --dataset "/artifacts/${pit_name}" \
    --output "/artifacts/models/${model_version}" \
    --model-version "$model_version"

  verify_and_stage_model_bundle "$host_model_candidate" "$ML_MODEL_DIR" "$snapshot_id" "$dataset_sha256"
  log "Published verified ONNX bundle ${model_version} to ${ML_MODEL_DIR}"

  log "[5/5] Recreating ml-inference to load and verify the new ONNX bundle..."
  ML_MODEL_DIR="$ML_MODEL_DIR" docker compose --profile ml up -d --build --force-recreate --no-deps ml-inference
  local healthy=0
  for _ in $(seq 1 15); do
    if docker compose --profile ml exec -T ml-inference \
      python -c "import urllib.request, sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).status == 200 else 1)" \
      >/dev/null 2>&1; then
      healthy=1
      break
    fi
    sleep 1
  done
  if [[ "$healthy" -ne 1 ]]; then
    fail "ml-inference did not pass /health after recreating with model ${model_version}"
  fi
  log "Offline pipeline complete: snapshot_id=${snapshot_id}, dataset_sha256=${dataset_sha256}, model=${model_version}"
}

cmd_dlq_check() {
  local lake_dir="$LAKE_DIR"
  local skip_mongo="${DLQ_SKIP_MONGO:-0}"

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --lake-dir)
        lake_dir="$2"
        shift 2
        ;;
      --skip-mongo)
        skip_mongo=1
        shift
        ;;
      *)
        fail "Unknown option for dlq-check: $1"
        ;;
    esac
  done

  local mongo_json='{"status":"SKIPPED","total":0,"pending":0,"replayed":0,"latest_failed_at":null,"breakdown":[]}'
  if [[ "$skip_mongo" != "1" ]]; then
    local mongo_cid=""
    if command -v docker >/dev/null 2>&1; then
      mongo_cid="$(docker compose ps -q mongodb 2>/dev/null || true)"
    fi
    if [[ -z "$mongo_cid" ]] || [[ "$(docker inspect -f '{{.State.Running}}' "$mongo_cid" 2>/dev/null || echo false)" != "true" ]]; then
      mongo_json='{"status":"NOT_INITIALIZED_OR_STOPPED","total":0,"pending":0,"replayed":0,"latest_failed_at":null,"breakdown":[],"guidance":"MongoDB container is not running. Start core stack with '\''make up'\'' to inspect dead_letter_events."}'
    else
      local raw_mongo
      if raw_mongo="$(docker compose exec -T mongodb mongosh --quiet "$MONGO_DB" --eval '
        const names = db.getCollectionNames();
        if (!names.includes("dead_letter_events")) {
          print(JSON.stringify({status:"NOT_INITIALIZED",total:0,pending:0,replayed:0,latest_failed_at:null,breakdown:[],guidance:"Collection dead_letter_events has not been created yet (0 failures recorded)."}));
        } else {
          const col = db.getCollection("dead_letter_events");
          const total = col.countDocuments({});
          const pending = col.countDocuments({status: "PENDING_REPLAY"});
          const replayed = col.countDocuments({status: "REPLAYED"});
          const latestDoc = col.find({}, {failed_at: 1, _id: 0}).sort({failed_at: -1}).limit(1).toArray();
          const breakdown = col.aggregate([
            {$group: {_id: {error_type: "$error_type", consumer: "$consumer_name", status: "$status"}, count: {$sum: 1}}},
            {$sort: {count: -1}},
            {$limit: 20}
          ]).toArray().map(r => ({
            error_type: (r._id && r._id.error_type) || "UNKNOWN",
            consumer: (r._id && r._id.consumer) || "UNKNOWN",
            status: (r._id && r._id.status) || "UNKNOWN",
            count: r.count
          }));
          print(JSON.stringify({
            status: "OK",
            total,
            pending,
            replayed,
            latest_failed_at: latestDoc.length && latestDoc[0].failed_at ? latestDoc[0].failed_at.toISOString() : null,
            breakdown
          }));
        }
      ' 2>/dev/null | tail -n 1)"; then
        if [[ -n "$raw_mongo" ]]; then
          mongo_json="$raw_mongo"
        fi
      else
        mongo_json='{"status":"UNREACHABLE","total":0,"pending":0,"replayed":0,"latest_failed_at":null,"breakdown":[],"guidance":"Could not query MongoDB dead_letter_events; check replica set health with '\''docker compose ps'\''."}'
      fi
    fi
  fi

  python3 - "$lake_dir" "$mongo_json" <<'PY'
import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

lake_dir = Path(sys.argv[1])
mongo = json.loads(sys.argv[2])

iceberg_root = lake_dir / "iceberg"
q_path = iceberg_root / "quarantine.sqlite3"
gen_path = iceberg_root / "generation.json"

replayed_keys = set()
if gen_path.is_file():
    try:
        gen_data = json.loads(gen_path.read_text(encoding="utf-8"))
        replayed_keys = {tuple(pair) for pair in (gen_data.get("replayed") or []) if len(pair) == 2}
    except (OSError, ValueError):
        replayed_keys = set()

if not q_path.is_file():
    lake = {
        "status": "NOT_INITIALIZED",
        "total": 0,
        "unreplayed": 0,
        "latest_quarantined_at": None,
        "breakdown": [],
        "guidance": f"Ledger {q_path} does not exist yet. It is created on the first Iceberg ETL run that writes quarantine records.",
    }
else:
    with closing(sqlite3.connect(f"{q_path.resolve().as_uri()}?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "quarantine" not in tables:
            lake = {
                "status": "NOT_INITIALIZED",
                "total": 0,
                "unreplayed": 0,
                "latest_quarantined_at": None,
                "breakdown": [],
                "guidance": f"Table 'quarantine' is missing in {q_path}. Run Iceberg ETL first.",
            }
        else:
            rows = db.execute(
                "SELECT quarantine_id, contract_version, reason_code, quarantined_at FROM quarantine"
            ).fetchall()
            total = len(rows)
            unreplayed = sum(
                1 for r in rows if (r["quarantine_id"], r["contract_version"]) not in replayed_keys
            )
            latest = max((r["quarantined_at"] for r in rows if r["quarantined_at"]), default=None)
            reason_rows = db.execute(
                "SELECT reason_code, COUNT(*) AS cnt FROM quarantine GROUP BY reason_code ORDER BY cnt DESC, reason_code ASC"
            ).fetchall()
            lake = {
                "status": "OK",
                "total": total,
                "unreplayed": unreplayed,
                "latest_quarantined_at": latest,
                "breakdown": [{"reason_code": r["reason_code"], "count": r["cnt"]} for r in reason_rows],
            }

print("=== Unified DLQ & Quarantine Report ===")
print(f"{'Store':<32} {'Status':<26} {'Total':>7} {'Actionable':>11} {'Latest Timestamp':<28}")
print("-" * 108)
print(
    f"{'MongoDB CDC dead_letter_events':<32} "
    f"{mongo['status']:<26} "
    f"{mongo.get('total', 0):>7} "
    f"{mongo.get('pending', 0):>11} "
    f"{str(mongo.get('latest_failed_at') or '-'):<28}"
)
print(
    f"{'Spark Iceberg quarantine':<32} "
    f"{lake['status']:<26} "
    f"{lake['total']:>7} "
    f"{lake['unreplayed']:>11} "
    f"{str(lake.get('latest_quarantined_at') or '-'):<28}"
)

if mongo.get("breakdown"):
    print("\nMongoDB CDC breakdown (error_type / consumer / status):")
    for item in mongo["breakdown"]:
        print(f"  - {item['error_type']} ({item['consumer']}, {item['status']}): {item['count']}")
if mongo.get("guidance"):
    print(f"\n[MongoDB CDC] {mongo['guidance']}")

if lake.get("breakdown"):
    print("\nSpark Iceberg quarantine breakdown (reason_code):")
    for item in lake["breakdown"]:
        print(f"  - {item['reason_code']}: {item['count']}")
if lake.get("guidance"):
    print(f"\n[Spark Quarantine] {lake['guidance']}")

if mongo.get("pending", 0) > 0:
    print("\nReplay MongoDB CDC DLQ:")
    print("  docker compose --profile always-on run --rm --no-deps cdc-hot-consumer python -m cdc.dlq_replay --execute")
if lake.get("unreplayed", 0) > 0:
    print("\nPreview & replay Spark Iceberg quarantine:")
    print("  docker compose --profile batch run --rm spark-etl dlq-replay --contract-version 1.0 --limit 20")
    print("  docker compose --profile batch run --rm spark-etl dlq-replay --contract-version 1.0 --limit 20 --execute")
PY
}

cmd_test() {
  exec bash "${ROOT_DIR}/scripts/run_regression_suite.sh" "${1:-all}"
}

main() {
  local cmd="${1:-help}"
  shift || true
  case "$cmd" in
    up) cmd_up "$@" ;;
    down) cmd_down "$@" ;;
    offline) cmd_offline "$@" ;;
    dlq-check) cmd_dlq_check "$@" ;;
    test) cmd_test "$@" ;;
    help|-h|--help) usage ;;
    *)
      usage >&2
      fail "Unknown command: $cmd"
      ;;
  esac
}

main "$@"
