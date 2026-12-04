# Exact event-time trending

From the repository root, run the headroom gate before starting the optional profile.

```bash
python3 benchmarks/streaming_preflight.py &&
  docker compose --profile always-on --profile streaming-v2 up -d --build
```

```bash
curl 'http://127.0.0.1:8080/api/v1/trending/products?precision=exact'
```

Start Compose only when preflight returns `READY`. The four additional services are capped at 2,816 MiB and 3 CPU. Redpanda Kafka and Schema Registry listen inside the Compose network. Leave host port 8081 available for `API_HOST_PORT` if needed.

The bridge publishes BSON inserts as Avro `1.x` envelopes to `clickstream.events.v1` with three fixed partitions, keyed by `session_id`. The Registry subject is `clickstream.events.v1-value` and checks backward transitive compatibility on registration. The checked-in `event-v1.0.avsc` preserves the first writer schema for compatibility tests. Use a new topic for breaking schemas or a partitioning migration. Mongo records that cannot be encoded go to `clickstream.events.dlq.v1`. The bridge stores its resume token in `cdc_checkpoints` only after broker delivery is acknowledged. On first start it stores an oplog position and seeds the rolling window from Mongo before recording bootstrap completion.

The worker owns all partitions in consumer group `clickstream.trending.exact.v1`. Redis stores the event index, deduplication, rejected events and processed offsets atomically under `streaming:v2:` and confirms AOF fsync before the worker commits offsets to Kafka. Replay on the same projection is idempotent. To investigate exclusions, read `streaming:v2:state` and export `streaming:v2:late` with `XRANGE`. The latter carries the rejected envelope or raw frame and Kafka partition and offset. Reconcile or compensate in Silver. Keep the original cutoff and exclusion IDs with evidence so historical online results can be reproduced.

The minimum active-partition watermark advances from maximum observed event time minus 300 seconds. A partition can become idle after 60 seconds at the end of its log. With every partition idle the watermark holds. Exact requests are available from the bootstrap coverage floor through the published watermark. The worker refreshes a 15-second readiness lease, and a missing lease or unavailable cutoff returns 503. The default v1 route continues to serve five-minute buckets.

This profile uses one broker replica and one exact worker. Redpanda retains up to 1 GiB per event partition and 256 MiB for the bridge DLQ, with segment overhead. The exact Redis has a 192 MiB logical memory cap and retains deduplication and finalized history for the lifetime of the projection. Watch Redis memory and Kafka lag when using sustained traffic. The projection stops advancing if storage cannot acknowledge writes or its offsets cannot be reconciled with the retained broker log. Preserve the broker and Redis volumes for ordinary restart. Use a fresh isolated stack to rebuild from Mongo when the retained broker history cannot support recovery.

## Verification

```bash
python3 -m pip install -r services/streaming-v2/requirements.txt
python3 -m unittest discover -s services/streaming-v2/tests -v
RUN_PHASE11_TESTS=1 bash scripts/run_regression_suite.sh
```

Set `STREAM_TEST_REDIS_URL` to a scratch Redis 7.2+ with AOF to run the Lua and fsync tests directly. The regression script provisions scratch Redis and runs the isolated broker smoke test when preflight allows it. The fixture barrier is enabled only in the isolated benchmark overlay.

For the optional performance gate, use valid paired Phase 10 baselines with their raw artifacts in the output directory, plus a deterministic simulator corpus large enough for 20 batch and 80 mixed iterations.

```bash
benchmarks/collect_baseline.sh --release paired --suite streaming --fixture FIXTURE_DIR --out BASELINE_DIR
python3 benchmarks/compare_releases.py --phase 11 --baseline BASELINE_DIR/v1.json \
  --candidate BASELINE_DIR/v2.json --out REPORT.md
```

Collection appends both tiers to the core baselines and uses fresh projects, alternating the release order per tier. The reports include full-catalog finalized-policy parity, full-Silver drift, side-output counts and per-tier k6 evidence. A low-disk or low-RAM host exits 2 with `DEFERRED` before any streaming image pull.
