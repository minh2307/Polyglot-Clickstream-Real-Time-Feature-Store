"""DuckDB reads only the snapshots in one published Iceberg generation."""

from dataclasses import dataclass
import json
import os
from pathlib import Path

import duckdb


@dataclass(frozen=True)
class IcebergSnapshot:
    metadata: Path
    snapshot_id: int


LakeSource = Path | IcebergSnapshot


def load_iceberg(conn: duckdb.DuckDBPyConnection) -> None:
    directory = os.getenv("DUCKDB_EXTENSION_DIR", "/opt/duckdb")
    conn.execute("SET autoinstall_known_extensions = false")
    conn.execute("SET extension_directory = ?", [directory])
    conn.execute("LOAD iceberg")


def published_tables(lake_dir: Path) -> dict[str, IcebergSnapshot]:
    root = (lake_dir / "iceberg").resolve()
    manifest = json.loads((root / "generation.json").read_text(encoding="utf-8"))
    sources = {}
    for name, entry in manifest["tables"].items():
        metadata = (root / entry["metadata_path"]).resolve()
        snapshot = entry["snapshot_id"]
        if not metadata.is_relative_to(root / "warehouse") or type(snapshot) is not int or snapshot <= 0:
            raise ValueError(f"Invalid published Iceberg snapshot for {name}")
        sources[name] = IcebergSnapshot(metadata, snapshot)
    return sources
