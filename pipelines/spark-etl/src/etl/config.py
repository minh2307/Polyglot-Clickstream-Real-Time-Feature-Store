"""Configuration loader for PySpark Bronze -> Silver -> Gold ETL pipelines."""

from dataclasses import dataclass
from datetime import datetime, timezone
import os
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class EtlConfig:
    """Immutable runtime settings for Spark ETL jobs."""

    lake_dir: Path
    spark_master: str
    driver_memory: str
    shuffle_partitions: int
    late_threshold_ms: int
    ingest_date: Optional[str]
    target_date: Optional[str]
    as_of_iso: Optional[str]

    @property
    def bronze_dir(self) -> Path:
        return self.lake_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.lake_dir / "silver" / "events"

    @property
    def quarantine_dir(self) -> Path:
        return self.lake_dir / "quarantine"

    @property
    def gold_dir(self) -> Path:
        return self.lake_dir / "gold"

    @property
    def tmp_dir(self) -> Path:
        return self.lake_dir / "_tmp"

    @classmethod
    def from_env(
        cls,
        ingest_date: Optional[str] = None,
        target_date: Optional[str] = None,
        as_of_iso: Optional[str] = None,
    ) -> "EtlConfig":
        lake_raw = os.getenv("LAKE_DIR", "/data/lake")
        return cls(
            lake_dir=Path(lake_raw),
            spark_master=os.getenv("SPARK_MASTER", "local[4]"),
            driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "1280m"),
            shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")),
            late_threshold_ms=int(os.getenv("LATE_EVENT_THRESHOLD_MS", "300000")),
            ingest_date=ingest_date or (os.getenv("INGEST_DATE") or None),
            target_date=target_date or (os.getenv("TARGET_DATE") or None),
            as_of_iso=as_of_iso or (os.getenv("AS_OF_TS") or None),
        )


def parse_utc_timestamp(raw_iso: Optional[str], fallback_date: Optional[str] = None) -> datetime:
    """Parses ISO-8601 UTC timestamp or defaults to end-of-day UTC for fallback_date."""
    if raw_iso:
        normalized = raw_iso.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    if fallback_date:
        day = datetime.strptime(fallback_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        return day.replace(hour=23, minute=59, second=59, microsecond=999000)
    now = datetime.now(timezone.utc)
    return now.replace(microsecond=(now.microsecond // 1000) * 1000)
