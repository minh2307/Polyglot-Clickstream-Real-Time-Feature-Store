"""Targeted QA audit tests for DuckDB Iceberg manifest validation and extension loading."""

import json

import pytest

from analytics.connection import create_duckdb_connection
from analytics.iceberg import load_iceberg, published_tables


def test_published_tables_rejects_traversal_and_invalid_snapshots(tmp_path):
    root = tmp_path / "iceberg"
    warehouse = root / "warehouse" / "clickstream" / "events" / "metadata"
    warehouse.mkdir(parents=True)
    meta = warehouse / "v1.metadata.json"
    meta.write_text("{}", encoding="utf-8")

    manifest = root / "generation.json"
    manifest.write_text(
        json.dumps(
            {
                "generation": 1,
                "tables": {
                    "events": {
                        "snapshot_id": 123456,
                        "metadata_path": "warehouse/clickstream/events/metadata/v1.metadata.json",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    tables = published_tables(tmp_path)
    assert tables["events"].snapshot_id == 123456
    assert tables["events"].metadata == meta.resolve()

    # Path traversal outside warehouse must be rejected.
    manifest.write_text(
        json.dumps(
            {
                "generation": 1,
                "tables": {
                    "events": {
                        "snapshot_id": 123456,
                        "metadata_path": "../../etc/passwd",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Invalid published Iceberg snapshot"):
        published_tables(tmp_path)

    # Non-positive or boolean snapshot_id must be rejected.
    for bad_id in (0, -5, True, "123"):
        manifest.write_text(
            json.dumps(
                {
                    "generation": 1,
                    "tables": {
                        "events": {
                            "snapshot_id": bad_id,
                            "metadata_path": "warehouse/clickstream/events/metadata/v1.metadata.json",
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="Invalid published Iceberg snapshot"):
            published_tables(tmp_path)


def test_load_iceberg_extension_offline():
    with create_duckdb_connection(memory_limit="256MB", threads=1) as conn:
        load_iceberg(conn)
        loaded = conn.execute(
            "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'iceberg'"
        ).fetchone()
        assert loaded is not None and loaded[0] is True
