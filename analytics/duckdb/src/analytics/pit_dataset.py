"""Reconstruct exact rolling vectors from a pinned Iceberg Silver snapshot."""

import csv
from datetime import datetime, timezone
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import tempfile

from .iceberg import load_iceberg, published_tables

HOUR = 3_600_000
DAY = 24 * HOUR
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
FEATURES = ("total_views_1h", "search_count_1h", "cart_add_count_24h",
            "view_count_1h", "cart_count_1h", "view_to_cart_rate_1h")

PIT = """
WITH specifications(feature, entity, kind, duration) AS (
    VALUES (1, 'user', 'product_view', 3600000), (2, 'user', 'search_query', 3600000),
           (3, 'user', 'add_to_cart', 86400000), (4, 'product', 'product_view', 3600000),
           (5, 'product', 'add_to_cart', 3600000)
), intervals AS (
    SELECT feature, entity, event_id, CASE entity WHEN 'user' THEN user_id ELSE product_id END AS entity_id,
           greatest(event_ms, ingested_ms) AS start_ms, event_ms + duration + 1 AS end_ms
    FROM pit_events JOIN specifications ON event_type = kind
    WHERE start_ms < end_ms AND entity_id IS NOT NULL
), deltas AS (
    SELECT entity, entity_id, feature, start_ms AS at_ms, 1 AS change FROM intervals
    UNION ALL
    SELECT entity, entity_id, feature, end_ms, -1 FROM intervals
), cumulative AS (
    SELECT entity, entity_id, at_ms,
           sum(sum(change) FILTER (WHERE feature = 1)) OVER history AS f1,
           sum(sum(change) FILTER (WHERE feature = 2)) OVER history AS f2,
           sum(sum(change) FILTER (WHERE feature = 3)) OVER history AS f3,
           sum(sum(change) FILTER (WHERE feature = 4)) OVER history AS f4,
           sum(sum(change) FILTER (WHERE feature = 5)) OVER history AS f5
    FROM deltas GROUP BY entity, entity_id, at_ms
    WINDOW history AS (PARTITION BY entity, entity_id ORDER BY at_ms ROWS UNBOUNDED PRECEDING)
), exclusions AS (
    SELECT a.ordinal, count(*) FILTER (WHERE feature = 1)::BIGINT AS x1,
           count(*) FILTER (WHERE feature = 2)::BIGINT AS x2, count(*) FILTER (WHERE feature = 3)::BIGINT AS x3,
           count(*) FILTER (WHERE feature = 4)::BIGINT AS x4, count(*) FILTER (WHERE feature = 5)::BIGINT AS x5
    FROM pit_anchors a JOIN intervals i ON a.anchor_event_id = i.event_id
     AND i.entity_id = CASE i.entity WHEN 'user' THEN a.user_id ELSE a.product_id END
     AND a.as_of_ms >= start_ms AND a.as_of_ms < end_ms
    GROUP BY a.ordinal
), vectors AS (
    SELECT a.*, e.event_type AS anchor_event_type,
           (coalesce(u.f1, 0) - coalesce(x.x1, 0))::BIGINT AS total_views_1h,
           (coalesce(u.f2, 0) - coalesce(x.x2, 0))::BIGINT AS search_count_1h,
           (coalesce(u.f3, 0) - coalesce(x.x3, 0))::BIGINT AS cart_add_count_24h,
           (coalesce(p.f4, 0) - coalesce(x.x4, 0))::BIGINT AS view_count_1h,
           (coalesce(p.f5, 0) - coalesce(x.x5, 0))::BIGINT AS cart_count_1h
    FROM pit_anchors a
    ASOF LEFT JOIN (SELECT * FROM cumulative WHERE entity = 'user') u
      ON a.user_id = u.entity_id AND a.as_of_ms >= u.at_ms
    ASOF LEFT JOIN (SELECT * FROM cumulative WHERE entity = 'product') p
      ON a.product_id = p.entity_id AND a.as_of_ms >= p.at_ms
    LEFT JOIN exclusions x ON a.ordinal = x.ordinal
    LEFT JOIN pit_events e ON a.anchor_event_id = e.event_id AND a.user_id = e.user_id
      AND greatest(e.event_ms, e.ingested_ms) <= a.as_of_ms
)
SELECT * EXCLUDE (ordinal, as_of_ms),
       CASE WHEN view_count_1h = 0 THEN 0.0 ELSE round(cart_count_1h / view_count_1h, 4) END AS view_to_cart_rate_1h,
       total_views_1h + search_count_1h + cart_add_count_24h = 0 AS user_history_missing,
       view_count_1h + cart_count_1h = 0 AS product_history_missing
FROM vectors ORDER BY ordinal
"""

# Same cycle ordering as the Silver-to-Gold funnel. A completion takes precedence
# over abandonment. An abandonment matures after the full attribution window.
LABELS = """
WITH ordered AS (
    SELECT *, CASE event_type
        WHEN 'add_to_cart' THEN 2 WHEN 'remove_from_cart' THEN 3 WHEN 'checkout_started' THEN 4
        WHEN 'checkout_completed' THEN 5 WHEN 'cart_abandon' THEN 6 ELSE 1 END AS priority,
        event_type IN ('checkout_completed', 'cart_abandon') AS closer
    FROM pit_events
    WHERE event_ms <= $cutoff AND ingested_ms <= $cutoff
), boundaries AS (
    SELECT *, row_number() OVER timeline AS sequence,
           NOT closer AND lag(closer, 1, false) OVER timeline AS next_cycle
    FROM ordered WINDOW timeline AS (PARTITION BY session_id ORDER BY event_ms, priority, event_id)
), cycles AS (
    SELECT *, CASE WHEN event_type = 'cart_abandon' AND cart_cycle IS NOT NULL THEN cart_cycle
                   ELSE 1 + sum(next_cycle::INTEGER) OVER (
                       PARTITION BY session_id ORDER BY sequence ROWS UNBOUNDED PRECEDING) END AS cycle
    FROM boundaries
), outcomes AS (
    SELECT a.ordinal,
           min(greatest(c.event_ms, c.ingested_ms)) FILTER (WHERE c.event_type = 'checkout_completed') AS completed,
           min(greatest(c.event_ms, c.ingested_ms)) FILTER (WHERE c.event_type = 'cart_abandon') AS abandoned,
           a.as_of_ms + 86400000 AS horizon
    FROM pit_anchors a
    JOIN cycles e ON a.anchor_event_id = e.event_id AND a.user_id = e.user_id
      AND (a.product_id = e.product_id OR e.event_type = 'checkout_started' AND EXISTS (
        SELECT 1 FROM unnest(from_json(e.items_json, '["JSON"]')) AS item(value)
        WHERE json_extract_string(value, '$.product_id') = a.product_id))
      AND e.event_type IN ('add_to_cart', 'checkout_started')
      AND greatest(e.event_ms, e.ingested_ms) <= a.as_of_ms
    JOIN cycles c ON c.session_id = e.session_id AND c.cycle = e.cycle
      AND c.sequence > e.sequence AND c.closer AND c.event_ms BETWEEN a.as_of_ms AND a.as_of_ms + 86400000
    GROUP BY a.ordinal, a.as_of_ms
)
UPDATE pit_anchors a SET
   label = CASE WHEN o.completed IS NOT NULL THEN 0 WHEN o.horizon <= $cutoff THEN 1 END,
   label_available_at = CASE WHEN o.completed IS NOT NULL THEN cast(epoch_ms(o.completed)::TIMESTAMPTZ AS VARCHAR)
       WHEN o.horizon <= $cutoff THEN cast(epoch_ms(greatest(o.abandoned, o.horizon))::TIMESTAMPTZ AS VARCHAR) END
FROM outcomes o WHERE a.ordinal = o.ordinal
"""


def _ms(value):
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("PIT timestamps require an explicit timezone")
    elapsed = dt - EPOCH
    return elapsed.days * DAY + elapsed.seconds * 1000 + elapsed.microseconds // 1000


def point_in_time(conn, events, anchors, labels_as_of=None):
    records = []
    for ordinal, row in enumerate(anchors):
        ids = [row[k] for k in ("anchor_event_id", "user_id", "product_id")]
        if any(not isinstance(value, str) or not value.strip() or len(value) > 128 for value in ids):
            raise ValueError("Invalid PIT anchor IDs")
        timestamp = _ms(row["as_of"])
        label = row.get("label")
        available = row.get("label_available_at") or None
        if label not in (None, "", "0", "1", 0, 1) or bool(available) != (label not in (None, "")):
            raise ValueError("PIT anchors require both a binary label and its availability, or neither")
        if available and _ms(available) < timestamp:
            raise ValueError("A label cannot be available before its anchor")
        records.append((ordinal, *ids, row["as_of"], timestamp, available, int(label) if available else None))
    conn.execute("""CREATE OR REPLACE TEMP TABLE pit_anchors (
        ordinal BIGINT, anchor_event_id VARCHAR, user_id VARCHAR, product_id VARCHAR, as_of VARCHAR,
        as_of_ms BIGINT, label_available_at VARCHAR, label INTEGER
    )""")
    if records:
        conn.executemany("INSERT INTO pit_anchors VALUES (?, ?, ?, ?, ?, ?, ?, ?)", records)
    events.create_view("_pit_silver", replace=True)
    items = "items_json" if "items_json" in events.columns else "NULL::VARCHAR AS items_json"
    conn.execute(f"""CREATE OR REPLACE TEMP TABLE pit_events AS SELECT event_id, user_id, product_id, session_id,
                 event_type, cart_cycle, {items}, epoch_ms(event_timestamp) AS event_ms,
                 epoch_ms(ingested_at) AS ingested_ms FROM _pit_silver""")
    if labels_as_of:
        conn.execute("UPDATE pit_anchors SET label=NULL, label_available_at=NULL")
        conn.execute(LABELS, {"cutoff": _ms(labels_as_of)})
    return conn.execute(PIT)


def write_dataset(conn, lake_dir, snapshot_id, anchors_path, output, labels_as_of=None):
    manifest = output.with_name(output.name + ".manifest.json")
    if snapshot_id <= 0 or anchors_path.resolve() in {output.resolve(), manifest.resolve()}:
        raise ValueError("Invalid PIT snapshot or output path")
    load_iceberg(conn)
    silver = published_tables(lake_dir)["events"]
    latest = json.loads(silver.metadata.read_text(encoding="utf-8"))
    parents = {snap["snapshot-id"]: snap.get("parent-snapshot-id") for snap in latest["snapshots"]}
    current = silver.snapshot_id
    while current in parents and current != snapshot_id:
        current = parents.pop(current)
    if current != snapshot_id or current not in parents:
        raise ValueError("PIT snapshot must be on the published Silver history")
    events = conn.sql("SELECT * FROM iceberg_scan(?, snapshot_from_id = ?)",
                      params=[str(silver.metadata), snapshot_id])
    raw = anchors_path.read_bytes()
    if anchors_path.suffix == ".csv":
        anchors = csv.DictReader(io.StringIO(raw.decode("utf-8")))
    else:
        anchors = (json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip())
    cursor = point_in_time(conn, events, anchors, labels_as_of)
    columns = [entry[0] for entry in cursor.description]
    output.parent.mkdir(parents=True, exist_ok=True)
    digest = sha256()
    rows = 0
    files = []
    try:
        with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as stream:
            files.append(Path(stream.name))
            while batch := cursor.fetchmany(1024):
                for values in batch:
                    encoded = (json.dumps(dict(zip(columns, values, strict=True)), allow_nan=False) + "\n").encode()
                    digest.update(encoded)
                    stream.write(encoded)
                rows += len(batch)
        info = {"snapshot_id": snapshot_id, "anchors_sha256": sha256(raw).hexdigest(), "dataset_sha256": digest.hexdigest(),
                "rows": rows, "feature_order": FEATURES, "labels_as_of": labels_as_of}
        with tempfile.NamedTemporaryFile(mode="w", dir=output.parent, delete=False) as stream:
            files.append(Path(stream.name))
            json.dump(info, stream)
        os.replace(files[0], output)
        os.replace(files[1], manifest)
    finally:
        for path in files:
            path.unlink(missing_ok=True)
    return info
