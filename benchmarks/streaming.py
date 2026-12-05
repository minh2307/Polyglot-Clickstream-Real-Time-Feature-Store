"""Phase 11 fixture barriers, isolated projection probes, and raw DuckDB evidence."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode

from compare_releases import require

ROOT = Path(__file__).resolve().parents[1]
ROLE_LIMITS = {"redpanda": (1.5, 1792), "streaming-redis": (.5, 512),
               "streaming-bridge": (.5, 256), "streaming-worker": (.5, 256)}
TOP_ROUTE = "/api/v1/trending/products"


def cutoffs(plan):
    anchor = datetime.fromisoformat(plan["anchor"])
    return (anchor - timedelta(minutes=5), anchor)


def milliseconds(value):
    return (value - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(milliseconds=1)


def exact_command(collection, *args):
    return json.loads(collection.call("exec", "-T", "streaming-redis", "redis-cli", "--json", *args))


def caught_up(collection, event_ids):
    ids = sorted(event_ids)
    return all(all(exact_command(collection, "SMISMEMBER", "bench:streaming:v2:seen", *ids[i:i + 256]))
               for i in range(0, len(ids), 256))


def finalize(collection, cutoff, wait_for):
    cutoff_ms = milliseconds(cutoff)
    collection.call("exec", "-T", "streaming-bridge", "python", "broker.py", "barrier", str(cutoff_ms))

    def endpoint():
        try:
            params = urlencode({"precision": "exact", "as_of": cutoff.isoformat()})
            body = json.loads(collection.http(f"{TOP_ROUTE}?{params}"))
            require(body["granularity"] == "event_time_exact_3600s"
                    and datetime.fromisoformat(body["as_of"]) == cutoff, "Wrong exact trending cutoff")
            return body
        except HTTPError as error:
            if error.code != 503:
                raise
            return None
        except URLError:
            return None

    return wait_for(endpoint, 45, f"exact trending watermark {cutoff.isoformat()}")


def policy_rejections(plan):
    warm_cutoff, _ = cutoffs(plan)
    return {event["event_id"]: "post_watermark"
            for event in (*plan["mixed"], *(event for batch in plan["batch"] for event in batch))
            if milliseconds(datetime.fromisoformat(event["event_timestamp"])) <= milliseconds(warm_cutoff)}


def capture(collection, plan, accepted, wait_for):
    _, cutoff = cutoffs(plan)
    cutoff_ms = milliseconds(cutoff)
    rejected = policy_rejections(plan)
    if collection.release == "v2":
        wait_for(lambda: caught_up(collection, accepted), 60, "Phase 11 durable measured events")
        top = finalize(collection, cutoff, wait_for)
        prefix = "bench:streaming:v2:"
        side_output = exact_command(collection, "XRANGE", prefix + "late", "-", "+")
        side = [dict(zip(values[::2], values[1::2], strict=True)) for _, values in side_output]
        require(all(item["event_id"] for item in side), "Exact projection received an unparseable fixture event")
        require({item["event_id"]: item["reason"] for item in side} == rejected,
                "Late event side output does not match the deterministic fixture barrier")
        script = (ROOT / "services/ingestion-serving-api/src/main/resources/lua/query_trending_exact.lua").read_text()
        rows = exact_command(collection, "EVAL", script, "3", prefix + "ready", prefix + "events", prefix + "cache",
                             str(cutoff_ms), "0", str(max(51, len(plan["products"]) + 1)))
        require(rows and rows[0] == cutoff_ms, "Exact projection did not return a finalized catalog")
        rows = list(zip(rows[1::2], map(int, rows[2::2]), strict=True))
        require([(item["product_id"], item["score"], item["rank"]) for item in top["items"]] ==
                [(product, score, i + 1) for i, (product, score) in enumerate(rows[:10])],
                "Exact API and full-catalog top 10 disagree")
    else:
        upper_bucket = (cutoff_ms // 300_000) * 300
        buckets = [f"bench:trending:products:5m:{upper_bucket - i * 300}" for i in range(13)]
        raw = json.loads(collection.call("exec", "-T", "redis", "redis-cli", "--json",
                                         "ZUNION", "13", *buckets, "WITHSCORES"))
        rows = [(product, float(score)) for product, score in raw]
        side = []
    return dict(as_of=cutoff.isoformat().replace("+00:00", "Z"), catalog=plan["products"],
                scores=dict(rows), rejected=rejected, side_output=side)
