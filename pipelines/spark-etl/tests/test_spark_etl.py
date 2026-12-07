"""PySpark ETL Phase 4 tests: Decimal precision, DQ quarantine, dedup, late merge, funnel & offline features."""

from decimal import Decimal
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from pyspark.sql.types import DecimalType
import pytest

from etl.bronze_to_silver import run_bronze_to_silver
from etl.config import EtlConfig
from etl.silver_to_gold import run_silver_to_gold
from etl.spark_session import create_spark_session


def test_short_batch_session_uses_tier_one_compilation_with_explicit_overrides():
    builder = MagicMock()
    builder.appName.return_value = builder.master.return_value = builder.config.return_value = builder
    with patch("etl.spark_session.SparkSession", builder=builder), patch("etl.spark_session.Path.is_file", return_value=False):
        create_spark_session(extra_conf={"spark.sql.shuffle.partitions": "3"})
    settings = dict(call.args for call in builder.config.call_args_list)
    assert settings["spark.driver.extraJavaOptions"] == "-XX:+TieredCompilation -XX:TieredStopAtLevel=1"
    assert settings["spark.executor.extraJavaOptions"] == settings["spark.driver.extraJavaOptions"]
    assert settings["spark.driver.memory"] == "768m"
    assert settings["spark.sql.shuffle.partitions"] == "3"
    assert settings["spark.ui.enabled"] == "false"
    assert settings["spark.sql.codegen.wholeStage"] == "false"


def test_optional_cds_archive_uses_auto_fallback_and_stderr_with_operator_overrides():
    builder = MagicMock()
    builder.appName.return_value = builder.master.return_value = builder.config.return_value = builder
    with patch("etl.spark_session.SparkSession", builder=builder), patch("etl.spark_session.Path.is_file", return_value=True):
        create_spark_session(extra_conf={"spark.executor.extraJavaOptions": "-XX:TieredStopAtLevel=2"})
    settings = dict(call.args for call in builder.config.call_args_list)
    assert "-Xshare:auto" in settings["spark.driver.extraJavaOptions"]
    assert "-XX:SharedArchiveFile=/opt/spark-cds/spark-etl.jsa" in settings["spark.driver.extraJavaOptions"]
    assert "-Xlog:cds*=warning:stderr" in settings["spark.driver.extraJavaOptions"]
    assert "ArchiveClassesAtExit" not in settings["spark.driver.extraJavaOptions"]
    assert settings["spark.executor.extraJavaOptions"] == "-XX:TieredStopAtLevel=2"


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(
        app_name="clickstream-etl-test",
        master="local[2]",
        driver_memory="768m",
        shuffle_partitions=2,
    )
    yield session
    session.stop()


def _write_jsonl(path: Path, records: list[object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for rec in records:
            if isinstance(rec, str):
                fh.write(rec + "\n")
            else:
                fh.write(json.dumps(rec) + "\n")


def _make_config(lake_dir: Path, ingest_date=None, target_date=None, as_of_iso=None) -> EtlConfig:
    return EtlConfig(
        lake_dir=lake_dir,
        spark_master="local[2]",
        driver_memory="768m",
        shuffle_partitions=2,
        late_threshold_ms=300_000,
        ingest_date=ingest_date,
        target_date=target_date,
        as_of_iso=as_of_iso,
    )


def test_bronze_to_silver_precision_dq_quarantine_and_late_incremental_merge(tmp_path: Path, spark) -> None:
    lake = tmp_path / "lake"

    day1_records = [
        {
            "event_id": "evt_day1_view_1",
            "schema_version": "1.0",
            "event_type": "product_view",
            "source": "web",
            "user_id": "user_01",
            "session_id": "sess_01",
            "event_timestamp": "2026-12-01T10:00:00.000Z",
            "ingested_at": "2026-12-01T10:05:00.000Z",  # exact 300_000 ms -> NOT late
            "payload": {"product_id": "prod_a", "category": "electronics", "price": "18500000.75"},
            "context": {"device": {"type": "desktop", "os": "linux"}, "utm": {"source": "google"}},
        },
        {
            "event_id": "evt_day1_search_dup",
            "schema_version": "1.0",
            "event_type": "search_query",
            "source": "web",
            "user_id": "user_01",
            "session_id": "sess_01",
            "event_timestamp": "2026-12-01T10:01:00.000Z",
            "ingested_at": "2026-12-01T10:01:02.000Z",
            "payload": {"keyword": "  Wireless   Headphones ", "result_count": 3},
            "context": None,
        },
        "{not valid json at all",
        {
            "event_id": "evt_bad_neg_price",
            "schema_version": "1.0",
            "event_type": "product_view",
            "source": "web",
            "user_id": "user_01",
            "session_id": "sess_01",
            "event_timestamp": "2026-12-01T10:02:00.000Z",
            "ingested_at": "2026-12-01T10:02:01.000Z",
            "payload": {"product_id": "prod_a", "category": "electronics", "price": "-5.00"},
        },
        {
            "event_id": "evt_bad_type",
            "schema_version": "1.0",
            "event_type": "made_up_event",
            "source": "web",
            "user_id": "user_01",
            "session_id": "sess_01",
            "event_timestamp": "2026-12-01T10:02:00.000Z",
            "ingested_at": "2026-12-01T10:02:01.000Z",
            "payload": {"foo": "bar"},
        },
    ]
    _write_jsonl(lake / "bronze" / "ingest_date=2026-12-01" / "events_1.jsonl", day1_records)

    res1 = run_bronze_to_silver(spark, _make_config(lake, ingest_date="2026-12-01"))
    assert res1.raw_rows == 5
    assert res1.valid_rows_deduped == 2
    assert res1.quarantined_rows == 3
    assert res1.written_event_dates == ["2026-12-01"]

    quarantine_df = spark.read.parquet(str(lake / "quarantine"))
    reasons = {r.quarantine_reason for r in quarantine_df.select("quarantine_reason").collect()}
    assert reasons == {"MALFORMED_JSON", "INVALID_NUMERIC_OR_MONETARY_FIELD", "INVALID_EVENT_TYPE"}

    day2_records = [
        # Updated duplicate for day 1 search with trimmed lowercased keyword update check
        {
            "event_id": "evt_day1_search_dup",
            "schema_version": "1.0",
            "event_type": "search_query",
            "source": "web",
            "user_id": "user_01",
            "session_id": "sess_01",
            "event_timestamp": "2026-12-01T10:01:00.000Z",
            "ingested_at": "2026-12-02T00:00:05.000Z",
            "payload": {"keyword": "  MacBook Pro 16 ", "result_count": 5},
        },
        # Late arriving event belonging to event_date=2026-12-01 ingested on 2026-12-02
        {
            "event_id": "evt_day1_late_filter",
            "schema_version": "1.0",
            "event_type": "filter_applied",
            "source": "mobile_app",
            "user_id": "user_01",
            "session_id": "sess_01",
            "event_timestamp": "2026-12-01T23:50:00.000Z",
            "ingested_at": "2026-12-02T00:10:00.000Z",  # 20 min lag -> late
            "payload": {"filters": {"brand": "Apple", "min_price": 1000}, "result_count": 4},
        },
        # Normal Day 2 event
        {
            "event_id": "evt_day2_view_1",
            "schema_version": "1.0",
            "event_type": "product_view",
            "source": "web",
            "user_id": "user_02",
            "session_id": "sess_02",
            "event_timestamp": "2026-12-02T08:00:00.000Z",
            "ingested_at": "2026-12-02T08:06:00.000Z",  # 360_000 ms > 300_000 -> late
            "payload": {"product_id": "prod_b", "category": "audio", "price": "0.25"},
        },
    ]
    _write_jsonl(lake / "bronze" / "ingest_date=2026-12-02" / "events_2.jsonl", day2_records)

    res2 = run_bronze_to_silver(spark, _make_config(lake, ingest_date="2026-12-02"))
    assert res2.written_event_dates == ["2026-12-01", "2026-12-02"]

    silver_df = spark.read.parquet(str(lake / "silver" / "events"))
    rows = {r.event_id: r for r in silver_df.collect()}

    # Partition merge preserved evt_day1_view_1, deduped evt_day1_search_dup, added evt_day1_late_filter
    assert set(rows.keys()) == {
        "evt_day1_view_1",
        "evt_day1_search_dup",
        "evt_day1_late_filter",
        "evt_day2_view_1",
    }
    assert isinstance(silver_df.schema["price"].dataType, DecimalType)
    assert silver_df.schema["price"].dataType == DecimalType(18, 2)
    assert rows["evt_day1_view_1"].price == Decimal("18500000.75")
    assert rows["evt_day1_view_1"].is_late_event is False
    assert rows["evt_day1_view_1"].ingestion_lag_ms == 300_000
    assert rows["evt_day1_search_dup"].search_keyword == "macbook pro 16"
    assert rows["evt_day1_late_filter"].is_late_event is True
    assert json.loads(rows["evt_day1_late_filter"].filters_json)["brand"] == "Apple"
    assert rows["evt_day2_view_1"].price == Decimal("0.25")
    assert rows["evt_day2_view_1"].is_late_event is True


def test_silver_to_gold_cross_day_funnel_cycles_and_offline_features(tmp_path: Path, spark) -> None:
    lake = tmp_path / "lake"
    as_of = "2026-12-02T01:00:00.000Z"

    records = [
        # Cross-day session sess_cross Cycle 1: starts 2026-12-01 23:55Z, completes 2026-12-02 00:10Z
        {
            "event_id": "evt_c1_view",
            "schema_version": "1.0",
            "event_type": "product_view",
            "source": "web",
            "user_id": "user_a",
            "session_id": "sess_cross",
            "event_timestamp": "2026-12-01T23:55:00.000Z",
            "ingested_at": "2026-12-01T23:55:01.000Z",
            "payload": {"product_id": "prod_x", "category": "laptop", "price": "18500000.75"},
            "context": {"device": {"type": "desktop"}, "utm": {"source": "direct"}},
        },
        {
            "event_id": "evt_c1_add",
            "schema_version": "1.0",
            "event_type": "add_to_cart",
            "source": "web",
            "user_id": "user_a",
            "session_id": "sess_cross",
            "event_timestamp": "2026-12-01T23:58:00.000Z",
            "ingested_at": "2026-12-01T23:58:01.000Z",
            "payload": {"product_id": "prod_x", "quantity": 1, "unit_price": "18500000.75"},
        },
        {
            "event_id": "evt_c1_start",
            "schema_version": "1.0",
            "event_type": "checkout_started",
            "source": "web",
            "user_id": "user_a",
            "session_id": "sess_cross",
            "event_timestamp": "2026-12-02T00:05:00.000Z",
            "ingested_at": "2026-12-02T00:05:01.000Z",
            "payload": {
                "cart_value": "18500000.75",
                "item_count": 1,
                "items": [{"product_id": "prod_x", "quantity": 1, "unit_price": "18500000.75"}],
            },
        },
        {
            "event_id": "evt_c1_done",
            "schema_version": "1.0",
            "event_type": "checkout_completed",
            "source": "web",
            "user_id": "user_a",
            "session_id": "sess_cross",
            "event_timestamp": "2026-12-02T00:10:00.000Z",
            "ingested_at": "2026-12-02T00:10:01.000Z",
            "payload": {
                "order_id": "ord_100",
                "total_amount": "18500000.75",
                "item_count": 1,
                "items": [{"product_id": "prod_x", "quantity": 1, "unit_price": "18500000.75"}],
            },
        },
        # Same session Cycle 2 on 2026-12-02 ending in cart_abandon
        {
            "event_id": "evt_c2_add",
            "schema_version": "1.0",
            "event_type": "add_to_cart",
            "source": "web",
            "user_id": "user_a",
            "session_id": "sess_cross",
            "event_timestamp": "2026-12-02T00:30:00.000Z",
            "ingested_at": "2026-12-02T00:30:01.000Z",
            "payload": {"product_id": "prod_x", "quantity": 2, "unit_price": "0.25"},
        },
        {
            "event_id": "evt_c2_abandon",
            "schema_version": "1.0",
            "event_type": "cart_abandon",
            "source": "system_inferrer",
            "user_id": "user_a",
            "session_id": "sess_cross",
            "event_timestamp": "2026-12-02T00:59:00.000Z",
            "ingested_at": "2026-12-02T00:59:01.000Z",
            "payload": {
                "abandoned_items": [{"product_id": "prod_x", "quantity": 2, "unit_price": "0.25"}],
                "cart_value": "0.50",
                "item_count": 2,
                "idle_duration_sec": 1740,
                "cart_cycle": 2,
                "abandon_reason": "INACTIVITY_TIMEOUT",
            },
        },
        # Session with both checkout_completed and spurious cart_abandon -> checkout_completed takes priority
        {
            "event_id": "evt_race_add",
            "schema_version": "1.0",
            "event_type": "add_to_cart",
            "source": "web",
            "user_id": "user_b",
            "session_id": "sess_race",
            "event_timestamp": "2026-12-01T12:00:00.000Z",
            "ingested_at": "2026-12-01T12:00:01.000Z",
            "payload": {"product_id": "prod_y", "quantity": 1, "unit_price": "50.00"},
        },
        {
            "event_id": "evt_race_abandon",
            "schema_version": "1.0",
            "event_type": "cart_abandon",
            "source": "system_inferrer",
            "user_id": "user_b",
            "session_id": "sess_race",
            "event_timestamp": "2026-12-01T12:30:00.000Z",
            "ingested_at": "2026-12-01T12:30:01.000Z",
            "payload": {
                "abandoned_items": [{"product_id": "prod_y", "quantity": 1, "unit_price": "50.00"}],
                "cart_value": "50.00",
                "item_count": 1,
                "idle_duration_sec": 1800,
                "cart_cycle": 1,
                "abandon_reason": "INACTIVITY_TIMEOUT",
            },
        },
        {
            "event_id": "evt_race_done",
            "schema_version": "1.0",
            "event_type": "checkout_completed",
            "source": "web",
            "user_id": "user_b",
            "session_id": "sess_race",
            "event_timestamp": "2026-12-01T12:30:05.000Z",
            "ingested_at": "2026-12-01T12:30:06.000Z",
            "payload": {
                "order_id": "ord_200",
                "total_amount": "50.00",
                "item_count": 1,
                "items": [{"product_id": "prod_y", "quantity": 1, "unit_price": "50.00"}],
            },
        },
        # Feature events relative to as_of = 2026-12-02T01:00:00Z (1h starts at 00:00:00Z inclusive)
        {
            "event_id": "evt_feat_1h_boundary_in",
            "schema_version": "1.0",
            "event_type": "product_view",
            "source": "web",
            "user_id": "user_a",
            "session_id": "sess_feat",
            "event_timestamp": "2026-12-02T00:00:00.000Z",  # exact lower bound -> included in 1h
            "ingested_at": "2026-12-02T00:00:01.000Z",
            "payload": {"product_id": "prod_x", "category": "laptop", "price": "18500000.75"},
        },
        {
            "event_id": "evt_feat_search_1h",
            "schema_version": "1.0",
            "event_type": "search_query",
            "source": "web",
            "user_id": "user_a",
            "session_id": "sess_feat",
            "event_timestamp": "2026-12-02T00:45:00.000Z",
            "ingested_at": "2026-12-02T00:45:01.000Z",
            "payload": {"keyword": "laptop", "result_count": 2},
        },
        {
            "event_id": "evt_feat_future_out",
            "schema_version": "1.0",
            "event_type": "product_view",
            "source": "web",
            "user_id": "user_a",
            "session_id": "sess_feat",
            "event_timestamp": "2026-12-02T01:00:00.001Z",  # after as_of -> excluded
            "ingested_at": "2026-12-02T01:00:01.000Z",
            "payload": {"product_id": "prod_x", "category": "laptop", "price": "18500000.75"},
        },
    ]
    _write_jsonl(lake / "bronze" / "ingest_date=2026-12-01" / "events_a.jsonl", records)
    run_bronze_to_silver(spark, _make_config(lake))

    # Build Day 1 funnel specifically -> cross-day Cycle 1 must land on 2026-12-01!
    res_day1 = run_silver_to_gold(spark, _make_config(lake, target_date="2026-12-01", as_of_iso=as_of))
    assert res_day1.funnel_dates == ["2026-12-01"]
    assert res_day1.funnel_rows == 2

    # Build Day 2 funnel -> must contain ONLY Cycle 2 (no leaked Cycle 1 completion!)
    res_day2 = run_silver_to_gold(spark, _make_config(lake, target_date="2026-12-02", as_of_iso=as_of))
    assert res_day2.funnel_dates == ["2026-12-02"]
    assert res_day2.funnel_rows == 2  # sess_cross Cycle 2 + sess_feat Cycle 1

    funnel_df = spark.read.parquet(str(lake / "gold" / "conversion_funnel_daily"))
    funnel_map = {(r.session_id, r.cart_cycle): r for r in funnel_df.collect()}

    c1 = funnel_map[("sess_cross", 1)]
    assert str(c1.event_date) == "2026-12-01"
    assert c1.reached_view is True
    assert c1.reached_add_to_cart is True
    assert c1.reached_checkout_started is True
    assert c1.reached_checkout_completed is True
    assert c1.terminal_outcome == "CHECKOUT_COMPLETED"
    assert c1.order_revenue == Decimal("18500000.75")

    c2 = funnel_map[("sess_cross", 2)]
    assert str(c2.event_date) == "2026-12-02"
    assert c2.is_abandoned is True
    assert c2.terminal_outcome == "CART_ABANDONED"
    assert c2.abandoned_cart_value == Decimal("0.50")

    race = funnel_map[("sess_race", 1)]
    assert race.terminal_outcome == "CHECKOUT_COMPLETED"
    assert race.is_abandoned is False
    assert race.abandoned_cart_value is None
    assert race.order_revenue == Decimal("50.00")

    # Verify offline user features for user_a at as_of=2026-12-02T01:00:00Z
    user_df = spark.read.parquet(str(lake / "gold" / "offline_user_features"))
    user_a = user_df.filter("user_id = 'user_a'").collect()[0]
    assert user_a.total_views_1h == 1  # evt_feat_1h_boundary_in only (c1_view outside 1h, future_out > as_of)
    assert user_a.search_count_1h == 1
    assert user_a.cart_add_count_24h == 2
    assert user_a.total_orders_24h == 1
    assert user_a.total_spend_24h == Decimal("18500000.75")

    # Verify offline product features for prod_x:
    # In 1h [00:00Z..01:00Z]: 1 view (1.0), 1 add (3.0), 1 checkout_started (4.0), 1 checkout_completed (5.0) => 13.0!
    prod_df = spark.read.parquet(str(lake / "gold" / "offline_product_features"))
    prod_x = prod_df.filter("product_id = 'prod_x'").collect()[0]
    assert prod_x.view_count_1h == 1
    assert prod_x.cart_count_1h == 1
    assert prod_x.view_to_cart_rate_1h == pytest.approx(1.0, abs=1e-4)
    assert prod_x.exact_trending_score_1h == pytest.approx(13.0, abs=1e-6)
    assert prod_x.purchase_units_24h == 1
    assert prod_x.revenue_24h == Decimal("18500000.75")


def test_dq_invalid_items_empty_lake_and_trending_dedup(tmp_path: Path, spark) -> None:
    empty_lake = tmp_path / "empty_lake"
    assert run_bronze_to_silver(spark, _make_config(empty_lake)).raw_rows == 0
    empty_gold = run_silver_to_gold(spark, _make_config(empty_lake, as_of_iso="2026-12-01T12:00:00Z"))
    assert empty_gold.funnel_rows == 0

    lake = tmp_path / "lake_dq"
    records = [
        # Corrupt checkout_started with negative unit_price inside items
        {
            "event_id": "evt_bad_item_price",
            "schema_version": "1.0",
            "event_type": "checkout_started",
            "source": "web",
            "user_id": "user_u1",
            "session_id": "sess_u1",
            "event_timestamp": "2026-12-01T11:30:00Z",
            "ingested_at": "2026-12-01T11:30:01Z",
            "payload": {
                "cart_value": "10.00",
                "item_count": 1,
                "items": [{"product_id": "prod_ok", "quantity": 1, "unit_price": "-1.00"}],
            },
        },
        # Valid checkout_completed with duplicate product_id in items -> trending weight counted once (+5.0),
        # while revenue sums both item lines (2 * 10.00 + 1 * 5.00 = 25.00)
        {
            "event_id": "evt_valid_multi_line",
            "schema_version": "1.0",
            "event_type": "checkout_completed",
            "source": "web",
            "user_id": "user_u1",
            "session_id": "sess_u1",
            "event_timestamp": "2026-12-01T11:45:00Z",
            "ingested_at": "2026-12-01T11:45:01Z",
            "payload": {
                "order_id": "ord_999",
                "total_amount": "25.00",
                "item_count": 3,
                "items": [
                    {"product_id": "prod_z", "quantity": 2, "unit_price": "10.00"},
                    {"product_id": "prod_z", "quantity": 1, "unit_price": "5.00"},
                ],
            },
        },
    ]
    _write_jsonl(lake / "bronze" / "ingest_date=2026-12-01" / "events_1.jsonl", records)
    b2s = run_bronze_to_silver(spark, _make_config(lake))
    assert b2s.quarantined_rows == 1
    assert b2s.valid_rows_deduped == 1

    run_silver_to_gold(spark, _make_config(lake, as_of_iso="2026-12-01T12:00:00Z"))
    prod_z = spark.read.parquet(str(lake / "gold" / "offline_product_features")).collect()[0]
    assert prod_z.exact_trending_score_1h == pytest.approx(5.0, abs=1e-6)
    assert prod_z.purchase_units_24h == 3
    assert prod_z.revenue_24h == Decimal("25.00")


def test_gold_funnel_enforces_view_order_and_24h_checkout_window(tmp_path: Path, spark) -> None:
    lake = tmp_path / "lake_funnel_rules"
    records = [
        # 1) Invalid order: add_to_cart BEFORE product_view -> reached_add_to_cart=False, reached_checkout_started=False
        {
            "event_id": "evt_ord_add",
            "schema_version": "1.0",
            "event_type": "add_to_cart",
            "source": "web",
            "user_id": "u_ord",
            "session_id": "sess_add_before_view",
            "event_timestamp": "2026-12-01T10:00:00Z",
            "ingested_at": "2026-12-01T10:00:01Z",
            "payload": {"product_id": "p1", "quantity": 1, "unit_price": "10.00"},
        },
        {
            "event_id": "evt_ord_view",
            "schema_version": "1.0",
            "event_type": "product_view",
            "source": "web",
            "user_id": "u_ord",
            "session_id": "sess_add_before_view",
            "event_timestamp": "2026-12-01T10:05:00Z",
            "ingested_at": "2026-12-01T10:05:01Z",
            "payload": {"product_id": "p1", "category": "tech", "price": "10.00"},
        },
        {
            "event_id": "evt_ord_chk",
            "schema_version": "1.0",
            "event_type": "checkout_started",
            "source": "web",
            "user_id": "u_ord",
            "session_id": "sess_add_before_view",
            "event_timestamp": "2026-12-01T10:10:00Z",
            "ingested_at": "2026-12-01T10:10:01Z",
            "payload": {
                "cart_value": "10.00",
                "item_count": 1,
                "items": [{"product_id": "p1", "quantity": 1, "unit_price": "10.00"}],
            },
        },
        # 2) Invalid 24h window: checkout_completed is 24h + 1s after checkout_started -> reached_checkout_completed=False
        {
            "event_id": "evt_24o_add",
            "schema_version": "1.0",
            "event_type": "add_to_cart",
            "source": "web",
            "user_id": "u_24o",
            "session_id": "sess_late_24h_over",
            "event_timestamp": "2026-12-01T10:00:00Z",
            "ingested_at": "2026-12-01T10:00:01Z",
            "payload": {"product_id": "p1", "quantity": 1, "unit_price": "10.00"},
        },
        {
            "event_id": "evt_24o_start",
            "schema_version": "1.0",
            "event_type": "checkout_started",
            "source": "web",
            "user_id": "u_24o",
            "session_id": "sess_late_24h_over",
            "event_timestamp": "2026-12-01T10:05:00Z",
            "ingested_at": "2026-12-01T10:05:01Z",
            "payload": {
                "cart_value": "10.00",
                "item_count": 1,
                "items": [{"product_id": "p1", "quantity": 1, "unit_price": "10.00"}],
            },
        },
        {
            "event_id": "evt_24o_done",
            "schema_version": "1.0",
            "event_type": "checkout_completed",
            "source": "web",
            "user_id": "u_24o",
            "session_id": "sess_late_24h_over",
            "event_timestamp": "2026-12-02T10:05:01Z",
            "ingested_at": "2026-12-02T10:05:02Z",
            "payload": {
                "order_id": "ord_24o",
                "total_amount": "10.00",
                "item_count": 1,
                "items": [{"product_id": "p1", "quantity": 1, "unit_price": "10.00"}],
            },
        },
        # 3) Valid exact 24h boundary -> reached_checkout_completed=True
        {
            "event_id": "evt_24e_add",
            "schema_version": "1.0",
            "event_type": "add_to_cart",
            "source": "web",
            "user_id": "u_24e",
            "session_id": "sess_exact_24h_ok",
            "event_timestamp": "2026-12-01T10:00:00Z",
            "ingested_at": "2026-12-01T10:00:01Z",
            "payload": {"product_id": "p1", "quantity": 1, "unit_price": "10.00"},
        },
        {
            "event_id": "evt_24e_start",
            "schema_version": "1.0",
            "event_type": "checkout_started",
            "source": "web",
            "user_id": "u_24e",
            "session_id": "sess_exact_24h_ok",
            "event_timestamp": "2026-12-01T10:05:00Z",
            "ingested_at": "2026-12-01T10:05:01Z",
            "payload": {
                "cart_value": "10.00",
                "item_count": 1,
                "items": [{"product_id": "p1", "quantity": 1, "unit_price": "10.00"}],
            },
        },
        {
            "event_id": "evt_24e_done",
            "schema_version": "1.0",
            "event_type": "checkout_completed",
            "source": "web",
            "user_id": "u_24e",
            "session_id": "sess_exact_24h_ok",
            "event_timestamp": "2026-12-02T10:05:00Z",
            "ingested_at": "2026-12-02T10:05:01Z",
            "payload": {
                "order_id": "ord_24e",
                "total_amount": "10.00",
                "item_count": 1,
                "items": [{"product_id": "p1", "quantity": 1, "unit_price": "10.00"}],
            },
        },
        # 4) Valid direct add_to_cart without product_view -> reached_add_to_cart=True, reached_checkout_completed=True
        {
            "event_id": "evt_nv_add",
            "schema_version": "1.0",
            "event_type": "add_to_cart",
            "source": "web",
            "user_id": "u_nv",
            "session_id": "sess_no_view_ok",
            "event_timestamp": "2026-12-01T10:00:00Z",
            "ingested_at": "2026-12-01T10:00:01Z",
            "payload": {"product_id": "p1", "quantity": 1, "unit_price": "10.00"},
        },
        {
            "event_id": "evt_nv_start",
            "schema_version": "1.0",
            "event_type": "checkout_started",
            "source": "web",
            "user_id": "u_nv",
            "session_id": "sess_no_view_ok",
            "event_timestamp": "2026-12-01T10:05:00Z",
            "ingested_at": "2026-12-01T10:05:01Z",
            "payload": {
                "cart_value": "10.00",
                "item_count": 1,
                "items": [{"product_id": "p1", "quantity": 1, "unit_price": "10.00"}],
            },
        },
        {
            "event_id": "evt_nv_done",
            "schema_version": "1.0",
            "event_type": "checkout_completed",
            "source": "web",
            "user_id": "u_nv",
            "session_id": "sess_no_view_ok",
            "event_timestamp": "2026-12-01T10:10:00Z",
            "ingested_at": "2026-12-01T10:10:01Z",
            "payload": {
                "order_id": "ord_nv",
                "total_amount": "10.00",
                "item_count": 1,
                "items": [{"product_id": "p1", "quantity": 1, "unit_price": "10.00"}],
            },
        },
    ]
    _write_jsonl(lake / "bronze" / "ingest_date=2026-12-01" / "events_1.jsonl", records)
    run_bronze_to_silver(spark, _make_config(lake))
    run_silver_to_gold(spark, _make_config(lake, as_of_iso="2026-12-02T12:00:00Z"))

    funnel_df = spark.read.parquet(str(lake / "gold" / "conversion_funnel_daily"))
    funnel_map = {(r.session_id, r.cart_cycle): r for r in funnel_df.collect()}

    r_ord = funnel_map[("sess_add_before_view", 1)]
    assert r_ord.reached_view is True
    assert r_ord.reached_add_to_cart is False
    assert r_ord.reached_checkout_started is False

    r_over = funnel_map[("sess_late_24h_over", 1)]
    assert r_over.reached_checkout_started is True
    assert r_over.reached_checkout_completed is False

    r_exact = funnel_map[("sess_exact_24h_ok", 1)]
    assert r_exact.reached_checkout_started is True
    assert r_exact.reached_checkout_completed is True

    r_nv = funnel_map[("sess_no_view_ok", 1)]
    assert r_nv.reached_view is False
    assert r_nv.reached_add_to_cart is True
    assert r_nv.reached_checkout_started is True
    assert r_nv.reached_checkout_completed is True


