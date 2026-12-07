"""Load JVM classes during image build using a disposable, generic 16-event lake."""

from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .config import EtlConfig
from .iceberg_lake import iceberg_conf, run_iceberg
from .spark_session import create_spark_session


def main():
    with TemporaryDirectory(prefix="spark-cds-") as temporary:
        root = Path(temporary)
        part = root / "bronze/ingest_date=2020-01-02"
        part.mkdir(parents=True)
        anchor = "2020-01-02T12:00:00Z"
        config = EtlConfig(root, "local[4]", "768m", 2, 300000, None, None, anchor)
        index, batches = root / "index.json", []
        spark = create_spark_session(master=config.spark_master, driver_memory=config.driver_memory,
                                    shuffle_partitions=config.shuffle_partitions, extra_conf=iceberg_conf(config))
        gateway = spark.sparkContext._gateway
        try:
            for batch in range(2):
                rows = []
                for offset in range(8):
                    number = batch * 8 + offset
                    row = dict(event_id=f"evt_appcds_generic_{number:04}", schema_version="1.0", source="simulator",
                               event_type="product_view", user_id=f"generic_user_{offset % 2}",
                               session_id=f"generic_session_{offset % 3}", event_timestamp="2020-01-02T11:59:00Z",
                               ingested_at=anchor, payload=dict(product_id="generic_product", category="generic", price="12.34"),
                               context=dict(device=dict(type="desktop", os="linux"), utm=dict(source="generic")))
                    if offset == 7:
                        row.update(event_type="checkout_completed", payload=dict(order_id=f"generic_order_{batch}", item_count=1,
                                   items=[dict(product_id="generic_product", quantity=1, unit_price="12.34")],
                                   total_amount="12.34", currency="USD"))
                    rows.append(row)
                path = part / f"train-{batch}.jsonl"
                data = b"".join((json.dumps(row, sort_keys=True) + "\n").encode() for row in rows)
                path.write_bytes(data)
                batches.append(dict(batch_seq=batch + 1, prev_batch_seq=batch, archive_status="COMMITTED",
                                    ingest_date="2020-01-02", file_path=path.relative_to(root / "bronze").as_posix(),
                                    event_count=len(rows), sha256=sha256(data).hexdigest()))
                index.write_text(json.dumps(batches))
                summary = run_iceberg(spark, config, index)
                if (summary["bronze_to_silver"]["valid_rows_deduped"] != (batch + 1) * 8
                        or summary["silver_to_gold"]["user_feature_rows"] != 2):
                    raise RuntimeError("Generic AppCDS training did not reconcile")
        finally:
            spark.stop()
            # The gateway must finish its archive dump before PID 1 exits or its temporary lake is removed.
            gateway.proc.stdin.close()
            returncode = gateway.proc.wait(timeout=90)
            if returncode != 0:
                raise RuntimeError(f"Archive training JVM exited {returncode}")


if __name__ == "__main__":
    main()
