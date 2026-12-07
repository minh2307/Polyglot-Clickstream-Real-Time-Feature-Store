from decimal import Decimal
from functools import partial
from hashlib import sha256
import json
import os
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from etl.config import EtlConfig
from etl.iceberg_lake import NAMESPACE, compact, generation, iceberg_conf, run_iceberg
from etl.lake_input import InputError
from etl.lake_replay import run_replay
from etl.spark_session import create_spark_session
from test_phase8_contract import view


AS_OF = "2026-01-03T01:00:00Z"
TABLE = f"{NAMESPACE}.events"
FUNNEL = f"{NAMESPACE}.conversion_funnel_daily"


def test_utc_day_extrema_match_exact_inclusive_rolling_windows():
    from itertools import combinations
    from types import SimpleNamespace
    from etl.iceberg_lake import DAY_MS, _impacted_days
    points = [-DAY_MS - 1, -DAY_MS, -1, 0, 1, DAY_MS - 1, DAY_MS, DAY_MS + 1, 8 * DAY_MS]
    anchors = {str(ms): (ms, None) for point in points for ms in (point - 1, point, point + 1, point + DAY_MS)}
    for count in (1, 2, 3):
        for events in combinations(points, count):
            groups = {}
            for timestamp in events:
                groups.setdefault(timestamp // DAY_MS, []).append(timestamp)
            touched = [SimpleNamespace(minimum=min(group), maximum=max(group)) for group in groups.values()]
            expected = {key for key, (ms, _) in anchors.items() if any(ms - DAY_MS <= event <= ms for event in events)}
            assert _impacted_days(anchors, touched) == expected


def archive(lake, index, day, events):
    batches = json.loads(index.read_text()) if index.exists() else []
    seq = len(batches) + 1
    path = Path(f"ingest_date={day}/batch-{seq}.jsonl")
    raw = b"".join(json.dumps(event).encode() + b"\n" for event in events)
    full = lake / "bronze" / path
    full.parent.mkdir(parents=True, exist_ok=True)
    full.write_bytes(raw)
    batches.append(dict(batch_seq=seq, prev_batch_seq=seq - 1, archive_status="COMMITTED",
                        ingest_date=day, file_path=path.as_posix(), event_count=len(events),
                        sha256=sha256(raw).hexdigest()))
    index.write_text(json.dumps(batches))
    return full


def spark_for(config):
    return create_spark_session(master="local[2]", driver_memory="1024m", shuffle_partitions=2,
                                extra_conf=iceberg_conf(config))


def test_archive_null_rate_and_sha_leave_checkpoint_unpublished(tmp_path):
    from etl.contract import Contract
    from etl.lake_input import stage_bronze
    from etl.config import parse_utc_timestamp

    root = tmp_path / "iceberg"
    root.mkdir()
    index = tmp_path / "index.json"
    config = EtlConfig(tmp_path, "local[2]", "1024m", 2, 300_000, None, None, AS_OF)
    stage = partial(stage_bronze, config, root, index, Contract.load("1.0"), parse_utc_timestamp(AS_OF),
                    {}, tmp_path / "valid.jsonl")
    bad = view(user_id=None)
    bronze = archive(tmp_path, index, "2026-01-03", [bad, view()])
    with pytest.raises(InputError, match="null-rate"):
        stage()
    assert generation(root)["checkpoint"] == {}
    assert json.loads((root / "dq-report.json").read_text())["missing"]["user_id"] == 1
    summary, code = run_replay(config, "1.0", 5, False, None)
    assert code == 0
    assert [item["outcome"] for item in summary["items"]] == ["UNRECOVERABLE"]
    corrupted = view(event_id="evt_with_unverified_archive")
    corrupted["payload"]["price"] = "12,34"
    bronze.write_bytes(bronze.read_bytes() + json.dumps(corrupted).encode() + b"\n")
    with pytest.raises(InputError, match="SHA-256"):
        stage()
    preview, code = run_replay(config, "1.0", 5, False, None)
    assert code == 1 and preview["eligible_replay_rows"] == 0
    assert any(item["outcome"] == "RETRYABLE_ERROR" for item in preview["items"])
    assert generation(root)["generation"] == 0


def payment(n, **overrides):
    return view(event_id=f"evt_payment_{n:02}", session_id=f"session_{n}", event_type="checkout_completed",
                payload={"order_id": f"order_{n}", "item_count": 1, "items": [
                    {"product_id": "product", "quantity": 1, "unit_price": "12.34"},
                ], "total_amount": "12.34", "currency": "USD"}, **overrides)


def spark_snapshot(spark, snapshot):
    points = spark.sql(f"""
        SELECT array_sort(collect_list(event_id)) AS ids, count(*) AS row_count,
               cast(coalesce(sum(total_amount), 0) AS decimal(18,2)) AS total
        FROM {TABLE} VERSION AS OF {snapshot["snapshot_id"]}
    """).first()
    return {**snapshot, "ids": points.ids, "row_count": points.row_count, "total": str(points.total)}


def test_late_merge_compaction_and_cross_engine_oracle(tmp_path):
    lake = Path(os.environ.get("PHASE8_FIXTURE_LAKE", tmp_path))
    index = lake / "index.json"
    config = EtlConfig(lake, "local[2]", "1024m", 2, 300_000, None, None, AS_OF)
    begin = view(event_id="evt_checkout_start", event_type="checkout_started",
                 payload={"cart_value": "12.34", "item_count": 1,
                          "items": [{"product_id": "product", "quantity": 1, "unit_price": "12.34"}]})
    abandon = view(event_id="evt_cart_abandon", event_type="cart_abandon", source="system_inferrer",
                   event_timestamp="2026-01-03T00:10:00Z", ingested_at="2026-01-03T00:10:01Z",
                   payload={"cart_value": "12.34", "item_count": 1, "cart_cycle": 1,
                            "idle_duration_sec": 900, "abandon_reason": "INACTIVITY_TIMEOUT",
                            "abandoned_items": begin["payload"]["items"]})
    original = view(event_id="evt_stale_only", session_id="stale_session", user_id="stale_user",
                    payload={"product_id": "stale_product", "category": "category", "price": "10"})
    archive(lake, index, "2026-01-03", [view(), begin, abandon, original] + [
        view(event_id=f"evt_small_file_{i}", session_id=f"extra_{i}") for i in range(8)
    ])
    spark = spark_for(config)
    try:
        from unittest.mock import patch
        from etl.iceberg_lake import _merge
        with patch("etl.iceberg_lake._merge", wraps=_merge) as merged_calls:
            first_run = run_iceberg(spark, config, index)
            assert all(call.args[1] != "events" for call in merged_calls.call_args_list)
            assert first_run["timing_ms"]["silver"] > 0 and first_run["timing_ms"]["gold"] > 0
        root = lake / "iceberg"
        first = generation(root)
        assert spark.table(FUNNEL).where("session_id = 'session'").first().terminal_outcome == "CART_ABANDONED"
        late = payment(1, event_timestamp="2026-01-02T23:59:00Z", ingested_at="2026-01-03T00:20:00Z")
        late["session_id"] = "session"
        moved = view(session_id="new_session", user_id="new_user", event_timestamp="2026-01-03T00:01:00Z",
                     ingested_at="2026-01-03T00:21:00Z")
        same_version = dict(moved, session_id="session")  # The winner is the later Bronze byte offset.
        relocated = dict(original, session_id="replacement_session", user_id="replacement_user",
                         ingested_at="2026-01-03T00:21:01Z", event_timestamp="2026-01-03T00:02:00Z",
                         payload={"product_id": "replacement_product", "category": "category", "price": "10"})
        archive(lake, index, "2026-01-03", [late, same_version, moved, relocated])

        def interrupted():
            raise RuntimeError("synthetic failure after Silver commit")

        with pytest.raises(RuntimeError, match="synthetic failure"):
            run_iceberg(spark, config, index, after_silver=interrupted)
        assert generation(root) == first
        assert spark.table(TABLE).where("event_id = 'evt_payment_01'").count() == 1

        def seed_small_files():
            # Use the same rows to give the compaction procedure four independent input files.
            data = spark.table(TABLE).where("event_date >= DATE '2026-01-01' AND event_date < DATE '2026-02-01'").localCheckpoint(eager=True)
            data.repartition(4).writeTo(TABLE).option("distribution-mode", "none").overwritePartitions()
            data.unpersist()

        run_iceberg(spark, config, index, after_silver=seed_small_files)
        merged = generation(root)
        assert len(merged["checkpoint"]) == 2
        cycle = spark.table(FUNNEL).where("session_id = 'session'").first()
        assert cycle.terminal_outcome == "CHECKOUT_COMPLETED"
        assert cycle.order_revenue == Decimal("12.34")
        assert spark.table(FUNNEL).where("session_id = 'stale_session'").count() == 0
        assert spark.table(f"{NAMESPACE}.offline_user_features").where("user_id = 'stale_user'").count() == 0
        assert spark.table(f"{NAMESPACE}.offline_product_features").where("product_id = 'stale_product'").count() == 0
        assert spark.table(TABLE).where("event_id = 'evt_12345678'").first().session_id == "new_session"
        metrics = compact(spark, config)
        compacted = generation(root)
        assert metrics["rewritten_data_files"] >= 4
        assert compacted["tables"]["events"]["snapshot_id"] != merged["tables"]["events"]["snapshot_id"]
        oracle = [spark_snapshot(spark, item["tables"]["events"]) for item in (first, merged, compacted)]
        assert [item["total"] for item in oracle] == ["0.00", "12.34", "12.34"]
        assert oracle[0]["row_count"] + 1 == oracle[1]["row_count"] == oracle[2]["row_count"]
        assert oracle[1]["ids"] == oracle[2]["ids"]
        (lake / "oracle.json").write_text(json.dumps(oracle))
    finally:
        spark.stop()


def test_dlq_replay_twice_recovers_eligible_rows_once(tmp_path):
    index = tmp_path / "index.json"
    good = view()
    rows = [good]
    for n in range(10):
        event = payment(n, event_timestamp="2026-01-02 23:59:00+0000")
        event["payload"]["total_amount"] = "12,34"
        rows.append(event)
    bad = view(event_id="evt_ambiguous")
    bad["payload"]["price"] = "1,234"
    rows.append(bad)
    archive(tmp_path, index, "2026-01-03", rows)
    config = EtlConfig(tmp_path, "local[2]", "1024m", 2, 300_000, None, None, AS_OF)
    spark = spark_for(config)
    run_iceberg(spark, config, index)
    spark.stop()
    root = tmp_path / "iceberg"
    first = generation(root)
    preview, code = run_replay(config, "1.0", 20, False, None)
    assert code == 0 and preview["eligible_replay_rows"] == 10 and preview["recovered_rows"] == 0
    assert generation(root) == first
    from unittest.mock import patch
    from etl.iceberg_lake import _merge
    with patch("etl.iceberg_lake._merge", wraps=_merge) as merged:
        execution, code = run_replay(config, "1.0", 20, True, spark_for)
    assert any(call.args[1] == "events" for call in merged.call_args_list)
    assert code == 0 and execution["recovery_rate"] >= .9
    assert execution["recovered_rows"] == 10
    second = generation(root)
    rerun, code = run_replay(config, "1.0", 20, True, spark_for)
    assert code == 0 and rerun["recovered_rows"] == 0
    assert {item["outcome"] for item in rerun["items"]} == {"ALREADY_REPLAYED", "UNRECOVERABLE"}
    assert generation(root) == second
    spark = spark_for(config)
    try:
        silver = spark.table(TABLE)
        assert silver.count() == silver.select("event_id").distinct().count() == 11
        assert silver.where("event_type = 'checkout_completed' AND total_amount = 12.34").count() == 10
        assert spark.table(FUNNEL).agg(F.sum("order_revenue")).first()[0] == Decimal("123.40")
    finally:
        spark.stop()


def test_reconciliation_preserves_decimal_nulls_and_duplicate_multiplicity(tmp_path):
    from etl.iceberg_lake import _same_rows
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    spark = spark_for(config)
    try:
        schema = 'id string, amount decimal(18,2)'
        expected = spark.createDataFrame([('x', Decimal('9999999999999999.99')), ('y', None)], schema)
        verified = _same_rows(expected, expected)
        assert sum(verified.values()) == 2 and ('x', Decimal('9999999999999999.99')) in verified
        with pytest.raises(InputError, match='reconciliation'):
            _same_rows(expected.unionByName(expected), expected)
        with pytest.raises(InputError, match='reconciliation'):
            _same_rows(spark.createDataFrame([('x', Decimal('9999999999999999.98')), ('y', None)], schema), expected)
        with pytest.raises(InputError, match='reconciliation'):
            _same_rows(spark.createDataFrame([('x', Decimal('9007199254740993.00'))], schema),
                       spark.createDataFrame([('x', 9007199254740992.0)], 'id string, amount double'))
    finally:
        spark.stop()
