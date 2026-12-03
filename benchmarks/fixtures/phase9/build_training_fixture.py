"""Build a deterministic Bronze fixture with completed, abandoned and censored cart cycles."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import sys


def write_fixture(lake: Path):
    anchors = []
    archives = {}
    base = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)

    def stamp(dt):
        return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    for i in range(28):
        dt = base + timedelta(days=0 if i < 18 else 3, minutes=i * 4)
        user, session, product = f"u_{i}", f"session_{i}", f"product_{i % 3}"
        def event(suffix, kind, when, payload, source="simulator"):
            doc = {"event_id": f"evt_pit_{i:04}_{suffix}", "schema_version": "1.0",
                   "event_type": kind, "source": source, "user_id": user, "session_id": session,
                   "event_timestamp": stamp(when), "ingested_at": stamp(when + timedelta(milliseconds=10)),
                   "payload": payload}
            archives.setdefault(doc["ingested_at"][:10], []).append(doc)
            return doc

        for view in range(1 + i % 6):
            event(f"view_{view}", "product_view", dt + timedelta(seconds=view),
                  {"product_id": product, "category": "fixture", "price": "12.34", "currency": "USD"})
        items = [{"product_id": product, "quantity": 1, "unit_price": "12.34"}]
        if i % 3:
            anchor = event("anchor", "add_to_cart", dt + timedelta(seconds=30),
                           {"product_id": product, "quantity": 1, "unit_price": "12.34", "currency": "USD"})
        else:
            anchor = event("anchor", "checkout_started", dt + timedelta(seconds=30),
                           {"items": items, "item_count": 1, "cart_value": "12.34", "currency": "USD"})
        anchors.append({"anchor_event_id": anchor["event_id"], "user_id": user, "product_id": product,
                        "as_of": anchor["ingested_at"]})
        if i in (6, 27):
            continue
        if i % 2:
            event("terminal", "cart_abandon", dt + timedelta(minutes=2),
                  {"abandoned_items": items, "item_count": 1, "cart_value": "12.34",
                   "idle_duration_sec": 90, "cart_cycle": 1, "abandon_reason": "INACTIVITY_TIMEOUT"},
                  "system_inferrer")
        else:
            event("terminal", "checkout_completed", dt + timedelta(minutes=2),
                  {"items": items, "item_count": 1, "order_id": f"order_{i}", "total_amount": "12.34", "currency": "USD"})

    index = []
    for seq, (day, events) in enumerate(sorted(archives.items()), 1):
        path = Path(f"ingest_date={day}/fixture.jsonl")
        archive = lake / "bronze" / path
        archive.parent.mkdir(parents=True, exist_ok=True)
        raw = "".join(json.dumps(row, sort_keys=True) + "\n" for row in events).encode()
        archive.write_bytes(raw)
        index.append(dict(batch_seq=seq, prev_batch_seq=seq - 1, archive_status="COMMITTED", ingest_date=day,
                          file_path=path.as_posix(), event_count=len(events), sha256=sha256(raw).hexdigest()))
    (lake / "bronze-index.json").write_text(json.dumps(index))
    (lake / "anchors.jsonl").write_text("".join(json.dumps(row) + "\n" for row in anchors))


if __name__ == "__main__":
    write_fixture(Path(sys.argv[1]))
