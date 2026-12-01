"""Configuration loader for CDC consumers and retention jobs."""

from dataclasses import dataclass
import os


@dataclass(frozen=True)
class CdcSettings:
    mongo_uri: str
    mongo_db: str
    bronze_dir: str
    cold_batch_max_events: int
    cold_flush_interval_sec: float
    max_retries: int
    retry_base_sec: float
    retention_days: int
    redis_host: str
    redis_port: int
    abandon_timeout_sec: int
    checkout_timeout_sec: int

    @classmethod
    def from_env(cls) -> "CdcSettings":
        return cls(
            mongo_uri=os.getenv(
                "MONGO_URI",
                "mongodb://mongodb:27017/clickstream_db?replicaSet=rs0",
            ),
            mongo_db=os.getenv("MONGO_DB", "clickstream_db"),
            bronze_dir=os.getenv("BRONZE_DIR", "/data/lake/bronze"),
            cold_batch_max_events=int(os.getenv("COLD_BATCH_MAX_EVENTS", "500")),
            cold_flush_interval_sec=float(os.getenv("COLD_FLUSH_INTERVAL_SEC", "5.0")),
            max_retries=int(os.getenv("CDC_MAX_RETRIES", "5")),
            retry_base_sec=float(os.getenv("CDC_RETRY_BASE_SEC", "0.5")),
            retention_days=int(os.getenv("RETENTION_DAYS", "30")),
            redis_host=os.getenv("REDIS_HOST", "redis"),
            redis_port=int(os.getenv("REDIS_PORT", "6379")),
            abandon_timeout_sec=int(os.getenv("ABANDON_TIMEOUT_SEC", "1800")),
            checkout_timeout_sec=int(os.getenv("CHECKOUT_TIMEOUT_SEC", "900")),
        )
