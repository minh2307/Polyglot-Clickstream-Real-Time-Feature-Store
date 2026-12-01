"""Configuration for DuckDB OLAP Analytics & Online/Offline Feature Parity checks."""

from dataclasses import dataclass
from datetime import datetime, timezone
import os
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class AnalyticsConfig:
    """Immutable runtime settings for DuckDB analytics and parity verification."""

    lake_dir: Path
    memory_limit: str
    threads: int
    api_base_url: str
    api_key: Optional[str]
    as_of_iso: Optional[str]

    @property
    def silver_events_dir(self) -> Path:
        return self.lake_dir / "silver" / "events"

    @property
    def gold_funnel_dir(self) -> Path:
        return self.lake_dir / "gold" / "conversion_funnel_daily"

    @property
    def gold_user_features_dir(self) -> Path:
        return self.lake_dir / "gold" / "offline_user_features"

    @property
    def gold_product_features_dir(self) -> Path:
        return self.lake_dir / "gold" / "offline_product_features"

    @classmethod
    def from_env(
        cls,
        api_base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        as_of_iso: Optional[str] = None,
    ) -> "AnalyticsConfig":
        return cls(
            lake_dir=Path(os.getenv("LAKE_DIR", "/data/lake")),
            memory_limit=os.getenv("DUCKDB_MEMORY_LIMIT", "768MB"),
            threads=int(os.getenv("DUCKDB_THREADS", "4")),
            api_base_url=(api_base_url or os.getenv("API_BASE_URL", "http://ingestion-serving-api:8080")).rstrip("/"),
            api_key=api_key if api_key is not None else (os.getenv("APP_SECURITY_API_KEY") or None),
            as_of_iso=as_of_iso or (os.getenv("AS_OF_TS") or None),
        )


def parse_utc_as_of(raw_iso: Optional[str]) -> datetime:
    if raw_iso:
        dt = datetime.fromisoformat(raw_iso.strip().replace("Z", "+00:00"))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    now = datetime.now(timezone.utc)
    return now.replace(microsecond=(now.microsecond // 1000) * 1000)
