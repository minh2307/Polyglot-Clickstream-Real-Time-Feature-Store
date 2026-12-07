"""End-to-end smoke run against an isolated Compose project after Phase 11 preflight."""

from datetime import datetime, timedelta, timezone
import json
import subprocess
import sys
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def main(base, *compose):
    def call(*args):
        return subprocess.check_output([*compose, *args], text=True, timeout=75).strip()

    def http(path, status, payload=None):
        body = json.dumps(payload).encode() if payload else None
        try:
            with urlopen(Request(f"{base}/api/v1{path}", body,
                                 {"Content-Type": "application/json"}), timeout=4) as response:
                if response.status == 200 and status == 503:
                    return None
                assert response.status == status, response.status
                return json.load(response)
        except HTTPError as error:
            if error.code != status:
                raise
            return json.load(error)

    def wait_for(probe, label):
        print(f"[PHASE11-CI] Waiting for {label}", flush=True)
        until = monotonic() + 60
        last_error = "probe returned no result"
        while monotonic() < until:
            try:
                if result := probe():
                    return result
            except (URLError, ConnectionError, subprocess.CalledProcessError) as error:
                last_error = str(error)
            sleep(1)
        raise RuntimeError(f"Timed out waiting for {label}: {last_error}")

    def event(sequence, timestamp, product):
        return dict(event_id=f"evt_phase11_{sequence:04}", event_type="product_view", source="simulator",
                    session_id="stream-session", user_id="stream-user", schema_version="1.0",
                    event_timestamp=timestamp.isoformat(), payload={"product_id": product,
                    "category": "category", "price": 0, "currency": "USD"})

    def seen(record):
        return call("exec", "-T", "streaming-redis", "redis-cli", "SISMEMBER",
                    "bench:streaming:v2:seen", record["event_id"]) == "1"

    def barrier(cutoff):
        call("exec", "-T", "streaming-bridge", "python", "broker.py", "barrier",
             str(int(cutoff.timestamp() * 1000)))

    route = "/trending/products"
    exact = route + "?precision=exact"
    wait_for(lambda: http(route, 200), "API approximate trending")
    assert http(route, 200)["granularity"] == "5m_bucket_13_approx"
    assert http(exact, 503)["error_code"] == "STORAGE_UNAVAILABLE"
    cutoff = datetime.now(timezone.utc).replace(microsecond=0)
    edge = cutoff - timedelta(hours=1)
    first, outside = event(1, edge, "p1"), event(2, edge - timedelta(milliseconds=1), "p3")
    assert http("/events", 202, first)["status"] == "ACCEPTED"
    assert http("/events", 202, outside)["status"] == "ACCEPTED"
    wait_for(lambda: seen(first) and seen(outside), "initial events in streaming Redis")

    call("kill", "-s", "SIGKILL", "streaming-bridge")
    upper = event(3, cutoff, "p2")
    assert http("/events", 202, upper)["status"] == "ACCEPTED"
    call("start", "streaming-bridge")
    wait_for(lambda: seen(upper), "bridge resume after SIGKILL")
    barrier(cutoff)
    snapshot = wait_for(lambda: http(exact, 200), "finalized exact trending watermark")
    assert datetime.fromisoformat(snapshot["as_of"]) == cutoff
    assert [(item["product_id"], item["score"]) for item in snapshot["items"]] == [("p1", 1), ("p2", 1)]
    assert http(exact + "&" + urlencode({"as_of": (cutoff + timedelta(milliseconds=1)).isoformat()}), 503)

    late = event(4, cutoff, "p3")
    assert http("/events", 202, late)["status"] == "ACCEPTED"
    wait_for(lambda: seen(late), "late event in streaming Redis")
    assert call("exec", "-T", "streaming-redis", "redis-cli", "HLEN", "bench:streaming:v2:offsets") == "3"
    assert call("exec", "-T", "streaming-redis", "redis-cli", "HGET",
                "bench:streaming:v2:state", "post_watermark") == "1"
    call("kill", "-s", "SIGKILL", "streaming-worker")
    wait_for(lambda: http(exact, 503), "worker readiness lease expiration")
    call("start", "streaming-worker")
    assert wait_for(lambda: http(exact, 200), "worker recovery and exact parity") == snapshot
    print("Phase 11 integration smoke PASS")


if __name__ == "__main__":
    main(*sys.argv[1:])
