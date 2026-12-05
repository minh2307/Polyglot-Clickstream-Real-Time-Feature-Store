"""Read-only CDC, Redis and lake metrics for the optional monitoring profile."""

import json
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path

from pymongo import MongoClient
from pymongo.errors import PyMongoError
from redis import Redis, RedisError

from .config import CdcSettings


def samples(mongo, redis, report_path, prefix=""):
    try:
        info = redis.info("all")
        lag = redis.get(prefix + "metrics:cdc:hot_lag_ms")
        metrics = {
            "clickstream_exporter_redis_up": 1,
            "clickstream_redis_used_memory_bytes": int(info["used_memory"]),
            "clickstream_redis_maxmemory_bytes": int(info["maxmemory"]),
            "clickstream_redis_noeviction": int(info["maxmemory_policy"] == "noeviction"),
            "clickstream_redis_evicted_keys_total": int(info["evicted_keys"]),
            "clickstream_redis_oom_errors_total": int(info.get("errorstat_OOM", {}).get("count", 0)),
        }
        if lag is not None:
            metrics["clickstream_cdc_hot_lag_seconds"] = int(lag) / 1000
    except (RedisError, ValueError, KeyError, TypeError):
        metrics = {"clickstream_exporter_redis_up": 0}
    try:
        watermark = mongo["bronze_archive_watermarks"].find_one(
            {"archive_status": "COMMITTED"}, {"archived_at": 1, "min_ingested_at": 1}, sort=[("batch_seq", -1)]
        )
        metrics["clickstream_exporter_mongodb_up"] = 1
        if watermark:
            metrics["clickstream_cdc_cold_lag_seconds"] = max(
                0, (watermark["archived_at"] - watermark["min_ingested_at"]).total_seconds()
            )
    except (PyMongoError, TypeError, KeyError):
        metrics["clickstream_exporter_mongodb_up"] = 0
    try:
        report = json.loads(report_path.read_text(encoding="utf-8"))
        total, invalid = report["verified_bronze_rows"], report["verified_quarantined_rows"]
        if type(total) is not int or type(invalid) is not int or not 0 <= invalid <= total:
            raise ValueError("Invalid DQ report counters")
        metrics["clickstream_dq_bronze_accepted_rows"] = total
        metrics["clickstream_dq_quarantined_rows"] = invalid
        if total:
            metrics["clickstream_dq_quarantine_rate"] = invalid / total
    except (OSError, KeyError, ValueError, TypeError):
        pass
    return "".join(
        f"# TYPE {name} {'counter' if name.endswith('_total') else 'gauge'}\n{name} {value}\n"
        for name, value in sorted(metrics.items())
    )


def main():
    settings = CdcSettings.from_env()
    mongo = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=1000, socketTimeoutMS=1000)
    redis = Redis(host=settings.redis_host, port=settings.redis_port, decode_responses=True,
                  socket_connect_timeout=1, socket_timeout=1)
    report = Path(os.getenv("DQ_REPORT", "/data/lake/iceberg/dq-report.json"))
    prefix = os.getenv("REDIS_KEY_PREFIX", "")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            body = samples(mongo[settings.mongo_db], redis, report, prefix).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    with mongo, redis, HTTPServer(("0.0.0.0", 9108), Handler) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
