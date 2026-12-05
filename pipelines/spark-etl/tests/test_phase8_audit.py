"""Targeted QA audit tests for Phase 8 contract, Iceberg merge, cross-day Gold, and DLQ replay."""

from datetime import date, datetime, timezone
from decimal import Decimal
import json

import pytest
from pyspark.sql import functions as F

from etl.config import EtlConfig, parse_utc_timestamp
from etl.contract import Contract, parse_record
from etl.iceberg_lake import NAMESPACE, commit_generation, generation, run_iceberg
from etl.lake_input import InputError, stage_record
from etl.lake_replay import run_replay
from test_phase8_contract import AS_OF, view
from test_phase8_lake import AS_OF as LAKE_AS_OF, TABLE, FUNNEL, archive, payment, spark_for


def test_contract_rejects_bools_nested_dups_and_system_source_mismatch():
    contract = Contract.load("1.0")
    assert parse_record(b'{"payload":{"price":"1.00","price":"2.00"}}') is None
    assert parse_record(b'{"n":Infinity}') is None

    bool_qty = view(event_type="add_to_cart", payload={"product_id": "p1", "quantity": True, "unit_price": "5.00"})
    assert contract.validate(bool_qty, AS_OF).reason == "INVALID_INTEGER"

    bool_price = view(payload={"product_id": "p1", "category": "c1", "price": True})
    assert contract.validate(bool_price, AS_OF).reason == "INVALID_MONEY"

    bad_abandon = view(
        event_type="cart_abandon",
        source="web_client",
        payload={
            "cart_value": "10.00",
            "item_count": 1,
            "cart_cycle": 1,
            "idle_duration_sec": 60,
            "abandon_reason": "TIMEOUT",
            "abandoned_items": [{"product_id": "p1", "quantity": 1, "unit_price": "10.00"}],
        },
    )
    assert contract.validate(bad_abandon, AS_OF).reason == "INVALID_SOURCE"

    bad_normal = view(source="system_inferrer")
    assert contract.validate(bad_normal, AS_OF).reason == "INVALID_SOURCE"


def test_contract_legacy_fallbacks_and_replay_money_edge_cases():
    contract = Contract.load("1.0")
    legacy = view()
    del legacy["schema_version"]
    del legacy["source"]
    res = contract.validate(legacy, AS_OF)
    assert res.document is not None
    assert res.document["schema_version"] == "1.0"
    assert res.document["source"] == "unknown"
    assert set(res.legacy) == {"schema_version", "source"}

    neg_zero = view()
    neg_zero["payload"]["price"] = "-0.00"
    assert contract.validate(neg_zero, AS_OF).document["payload"]["price"] == "0.00"

    grouped = view()
    grouped["payload"]["price"] = "1,234.56"
    assert contract.validate(grouped, AS_OF).reason == "INVALID_MONEY"
    assert contract.validate(grouped, AS_OF, repair=True).document["payload"]["price"] == "1234.56"

    for bad_price in ("-12,34", "1.234,567", "1,234"):
        bad = view()
        bad["payload"]["price"] = bad_price
        assert contract.validate(bad, AS_OF, repair=True).reason == "INVALID_MONEY"


def test_cross_day_late_event_order_dedup_and_currency_guard(tmp_path):
    index = tmp_path / "index.json"
    config = EtlConfig(tmp_path, "local[2]", "1024m", 2, 300_000, None, None, LAKE_AS_OF)

    v_day1 = view(
        event_id="evt_day1_view",
        user_id="u_cross",
        session_id="s_cross",
        event_timestamp="2026-01-02T23:00:00Z",
        ingested_at="2026-01-02T23:01:00Z",
    )
    archive(tmp_path, index, "2026-01-02", [v_day1])

    spark = spark_for(config)
    try:
        run_iceberg(spark, config, index)

        # Late checkout_completed on 2026-01-02 (order_98) + producer retry on order_99 across days.
        late_order_98 = payment(
            98,
            user_id="u_cross",
            event_timestamp="2026-01-02T23:30:00Z",
            ingested_at="2026-01-03T00:09:00Z",
        )
        late_order_98["event_id"] = "evt_order_late_98"
        late_order_98["session_id"] = "s_cross"
        late_order_98["payload"]["total_amount"] = "10.00"
        late_order = payment(
            99,
            user_id="u_cross",
            event_timestamp="2026-01-02T23:30:00Z",
            ingested_at="2026-01-03T00:10:00Z",
        )
        late_order["event_id"] = "evt_order_retry_1"
        late_order["session_id"] = "s_cross"
        retry_order = payment(
            99,
            user_id="u_cross",
            event_timestamp="2026-01-03T00:05:00Z",
            ingested_at="2026-01-03T00:15:00Z",
        )
        retry_order["event_id"] = "evt_order_retry_2"
        retry_order["session_id"] = "s_cross"
        archive(tmp_path, index, "2026-01-03", [late_order_98, late_order, retry_order])
        run_iceberg(spark, config, index)

        total_rev = spark.table(FUNNEL).agg(F.sum("order_revenue")).first()[0]
        assert total_rev == Decimal("22.34")

        users = spark.table(f"{NAMESPACE}.offline_user_features")
        day2_user = users.where((F.col("user_id") == "u_cross") & (F.col("as_of_date") == date(2026, 1, 2))).first()
        day3_user = users.where((F.col("user_id") == "u_cross") & (F.col("as_of_date") == date(2026, 1, 3))).first()
        assert day2_user is not None and day2_user.total_spend_24h == Decimal("10.00")
        assert day3_user is not None and day3_user.total_spend_24h == Decimal("22.34")

        # Mixed currency must fail closed before publishing a new generation.
        prior_gen = generation(tmp_path / "iceberg")
        eur_order = payment(
            100,
            user_id="u_eur",
            event_timestamp="2026-01-03T00:20:00Z",
            ingested_at="2026-01-03T00:21:00Z",
        )
        eur_order["event_id"] = "evt_order_eur_01"
        eur_order["session_id"] = "s_eur"
        eur_order["payload"]["currency"] = "EUR"
        archive(tmp_path, index, "2026-01-03", [eur_order])
        with pytest.raises(InputError, match="currencies"):
            run_iceberg(spark, config, index)
        assert generation(tmp_path / "iceberg") == prior_gen
    finally:
        spark.stop()


def test_dlq_replay_crash_recovery_preserves_idempotency(tmp_path):
    index = tmp_path / "index.json"
    bad_pay = payment(7, event_timestamp="2026-01-02 23:59:00+0000")
    bad_pay["payload"]["total_amount"] = "12,34"
    archive(tmp_path, index, "2026-01-03", [view(), bad_pay])

    config = EtlConfig(tmp_path, "local[2]", "1024m", 2, 300_000, None, None, LAKE_AS_OF)
    spark = spark_for(config)
    try:
        run_iceberg(spark, config, index)
    finally:
        spark.stop()

    root = tmp_path / "iceberg"
    prior = generation(root)
    assert prior["replayed"] == []

    # Simulate a crash after Silver commit during replay by staging and calling commit_generation with after_silver.
    contract = Contract.load("1.0")
    now = parse_utc_timestamp(LAKE_AS_OF)
    staging = tmp_path / "replay_crash.jsonl"
    with staging.open("w", encoding="utf-8") as stream:
        fixed = contract.validate(bad_pay, now, repair=True).document
        digest = stage_record(stream, fixed, "bronze/ingest_date=2026-01-03/batch-1.jsonl", 0, "0" * 64, "2026-01-03")
    spark = spark_for(config)
    try:
        with pytest.raises(RuntimeError, match="crash"):
            commit_generation(
                spark,
                config,
                root,
                prior,
                contract,
                staging,
                {"input_files": 0, "raw_rows": 1, "quarantined_rows": 0},
                prior["checkpoint"],
                now,
                replay_candidates={"q_synthetic": (fixed["event_id"], digest)},
                after_silver=lambda: (_ for _ in ()).throw(RuntimeError("crash")),
            )
    finally:
        spark.stop()

    assert generation(root) == prior

    # Now execute real dlq-replay twice: first recovers once, second reports ALREADY_REPLAYED.
    exec1, code1 = run_replay(config, "1.0", 10, True, spark_for)
    assert code1 == 0 and exec1["recovered_rows"] == 1
    assert len(generation(root)["replayed"]) == 1

    exec2, code2 = run_replay(config, "1.0", 10, True, spark_for)
    assert code2 == 0 and exec2["recovered_rows"] == 0
    assert [item["outcome"] for item in exec2["items"]] == ["ALREADY_REPLAYED"]

    spark = spark_for(config)
    try:
        assert spark.table(TABLE).count() == 2
        assert spark.table(FUNNEL).agg(F.sum("order_revenue")).first()[0] == Decimal("12.34")
    finally:
        spark.stop()
