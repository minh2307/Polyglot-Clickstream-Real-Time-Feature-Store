"""Silver Parquet -> Gold Parquet marts (conversion_funnel_daily, offline_user_features, offline_product_features)."""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DecimalType, LongType, StringType, StructField, StructType

from .config import EtlConfig, parse_utc_timestamp

CHECKOUT_ITEM_SCHEMA = ArrayType(
    StructType(
        [
            StructField("product_id", StringType(), True),
            StructField("quantity", StringType(), True),
            StructField("unit_price", StringType(), True),
        ]
    )
)


@dataclass(frozen=True)
class SilverToGoldResult:
    """Summary row counts written to each Gold mart."""

    funnel_rows: int
    user_feature_rows: int
    product_feature_rows: int
    funnel_dates: list[str]
    as_of_date: str


def _list_silver_partitions(
    silver_dir: Path,
    min_date: Optional[date] = None,
    max_date: Optional[date] = None,
) -> list[str]:
    if not silver_dir.exists():
        return []
    paths: list[str] = []
    for part in sorted(silver_dir.glob("event_date=*")):
        if not part.is_dir():
            continue
        date_str = part.name.split("=", 1)[1]
        try:
            d = date.fromisoformat(date_str)
        except ValueError:
            continue
        if min_date and d < min_date:
            continue
        if max_date and d > max_date:
            continue
        if any(part.glob("*.parquet")):
            paths.append(str(part))
    return paths


def _read_silver(
    spark: SparkSession,
    silver_dir: Path,
    min_date: Optional[date] = None,
    max_date: Optional[date] = None,
) -> Optional[DataFrame]:
    part_paths = _list_silver_partitions(silver_dir, min_date=min_date, max_date=max_date)
    if not part_paths:
        return None
    return spark.read.option("basePath", str(silver_dir)).parquet(*part_paths)


def conversion_funnel(silver_df: DataFrame, *, deterministic: bool = False) -> DataFrame:
    step_prio = (
        F.when(F.col("event_type").isin("product_view", "search_query", "filter_applied"), F.lit(1))
        .when(F.col("event_type") == "add_to_cart", F.lit(2))
        .when(F.col("event_type") == "remove_from_cart", F.lit(3))
        .when(F.col("event_type") == "checkout_started", F.lit(4))
        .when(F.col("event_type") == "checkout_completed", F.lit(5))
        .when(F.col("event_type") == "cart_abandon", F.lit(6))
        .otherwise(F.lit(1))
    )

    order_win = Window.partitionBy("session_id").orderBy(
        F.col("event_timestamp").asc(),
        step_prio.asc(),
        F.col("event_id").asc(),
    )
    running_win = order_win.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    with_cycles = (
        silver_df.withColumn("_step_prio", step_prio)
        .withColumn("_is_closer", F.when(F.col("event_type").isin("checkout_completed", "cart_abandon"), 1).otherwise(0))
        .withColumn("_prev_is_closer", F.coalesce(F.lag("_is_closer", 1).over(order_win), F.lit(0)))
        .withColumn("_starts_cycle", F.when((F.col("_is_closer") == 0) & (F.col("_prev_is_closer") == 1), 1).otherwise(0))
        .withColumn("_computed_cycle", F.sum("_starts_cycle").over(running_win) + F.lit(1))
        .withColumn(
            "effective_cart_cycle",
            F.when(
                (F.col("event_type") == "cart_abandon") & F.col("cart_cycle").isNotNull(),
                F.col("cart_cycle"),
            ).otherwise(F.col("_computed_cycle").cast("int")),
        )
    )

    pick = F.first
    if deterministic:
        def pick(column, ignorenulls=True):
            sort_key = F.struct("event_timestamp", "_step_prio", "event_id")
            return F.min_by(column, F.when(F.col(column).isNotNull(), sort_key))

    return (
        with_cycles.groupBy("session_id", F.col("effective_cart_cycle").alias("cart_cycle"))
        .agg(
            pick("user_id", ignorenulls=True).alias("user_id"),
            F.min("event_timestamp").alias("funnel_first_event_ts"),
            F.min(F.when(F.col("event_type") == "product_view", F.col("event_timestamp"))).alias("first_view_ts"),
            F.min(F.when(F.col("event_type") == "add_to_cart", F.col("event_timestamp"))).alias("first_add_to_cart_ts"),
            F.min(F.when(F.col("event_type") == "checkout_started", F.col("event_timestamp"))).alias(
                "first_checkout_started_ts"
            ),
            F.max(F.when(F.col("event_type") == "checkout_completed", F.col("event_timestamp"))).alias(
                "checkout_completed_ts"
            ),
            F.max(F.when(F.col("event_type") == "cart_abandon", F.col("event_timestamp"))).alias("cart_abandon_ts"),
            F.sum(
                F.when(
                    F.col("event_type") == "checkout_completed",
                    F.coalesce(F.col("total_amount"), F.lit(0).cast(DecimalType(18, 2))),
                ).otherwise(F.lit(0).cast(DecimalType(18, 2)))
            )
            .cast(DecimalType(18, 2))
            .alias("order_revenue"),
            F.max(F.when(F.col("event_type") == "cart_abandon", F.col("cart_value")))
            .cast(DecimalType(18, 2))
            .alias("_raw_abandoned_value"),
            pick("device_type", ignorenulls=True).alias("device_type"),
            pick("utm_source", ignorenulls=True).alias("utm_source"),
            F.count("*").alias("event_count"),
        )
        .withColumn("reached_view", F.col("first_view_ts").isNotNull())
        .withColumn(
            "reached_add_to_cart",
            F.col("first_add_to_cart_ts").isNotNull()
            & (F.col("first_view_ts").isNull() | (F.col("first_add_to_cart_ts") >= F.col("first_view_ts"))),
        )
        .withColumn(
            "reached_checkout_started",
            F.col("reached_add_to_cart")
            & F.col("first_checkout_started_ts").isNotNull()
            & (F.col("first_checkout_started_ts") >= F.col("first_add_to_cart_ts")),
        )
        .withColumn(
            "reached_checkout_completed",
            F.col("reached_checkout_started")
            & F.col("checkout_completed_ts").isNotNull()
            & (F.col("checkout_completed_ts") >= F.col("first_checkout_started_ts"))
            & (
                (F.unix_millis(F.col("checkout_completed_ts")) - F.unix_millis(F.col("first_checkout_started_ts")))
                <= F.lit(86_400_000)
            ),
        )
        # Prioritize checkout_completed if both checkout_completed and cart_abandon exist on same cycle.
        .withColumn(
            "is_abandoned",
            F.col("checkout_completed_ts").isNull() & F.col("cart_abandon_ts").isNotNull(),
        )
        .withColumn(
            "abandoned_cart_value",
            F.when(F.col("is_abandoned"), F.col("_raw_abandoned_value")).otherwise(
                F.lit(None).cast(DecimalType(18, 2))
            ),
        )
        .withColumn(
            "terminal_outcome",
            F.when(F.col("checkout_completed_ts").isNotNull(), F.lit("CHECKOUT_COMPLETED"))
            .when(F.col("cart_abandon_ts").isNotNull(), F.lit("CART_ABANDONED"))
            .when(F.col("first_checkout_started_ts").isNotNull(), F.lit("CHECKOUT_STARTED"))
            .when(F.col("first_add_to_cart_ts").isNotNull(), F.lit("ADD_TO_CART"))
            .otherwise(F.lit("VIEW_OR_BROWSE")),
        )
        .drop("_raw_abandoned_value")
        .withColumn("event_date", F.to_date(F.col("funnel_first_event_ts")))
    )


def build_conversion_funnel_daily(
    spark: SparkSession,
    config: EtlConfig,
    target_date_str: Optional[str] = None,
) -> tuple[int, list[str]]:
    """Computes (session_id, cart_cycle) funnel mart with 24h cross-day attribution and checkout priority."""
    target_day = date.fromisoformat(target_date_str) if target_date_str else None
    min_read = (target_day - timedelta(days=1)) if target_day else None
    max_read = (target_day + timedelta(days=1)) if target_day else None

    silver_df = _read_silver(spark, config.silver_dir, min_date=min_read, max_date=max_read)
    if silver_df is None:
        return 0, []

    grouped = conversion_funnel(silver_df)

    if target_day:
        grouped = grouped.filter(F.col("event_date") == F.lit(target_day))

    dates = sorted(r[0].isoformat() for r in grouped.select("event_date").distinct().collect() if r[0] is not None)
    if not dates:
        return 0, []

    row_count = grouped.count()
    out_dir = config.gold_dir / "conversion_funnel_daily"
    grouped.repartition("event_date").write.mode("overwrite").partitionBy("event_date").parquet(str(out_dir))
    return row_count, dates


def offline_features(silver_df: DataFrame, as_of_dt: datetime) -> tuple[DataFrame, DataFrame]:
    as_of_ms = int(as_of_dt.timestamp() * 1000)
    cutoff_1h_ms = as_of_ms - 3_600_000
    cutoff_24h_ms = as_of_ms - 86_400_000
    as_of_date_val = as_of_dt.date()
    windowed_df = silver_df.withColumn(
        "event_ts_ms",
        (F.unix_micros(F.col("event_timestamp")) / F.lit(1000)).cast(LongType()),
    ).filter((F.col("event_ts_ms") >= F.lit(cutoff_24h_ms)) & (F.col("event_ts_ms") <= F.lit(as_of_ms)))

    in_1h = (F.col("event_ts_ms") >= F.lit(cutoff_1h_ms)) & (F.col("event_ts_ms") <= F.lit(as_of_ms))
    as_of_ts_lit = F.lit(as_of_dt).cast("timestamp")
    as_of_date_lit = F.lit(as_of_date_val).cast("date")

    user_df = (
        windowed_df.groupBy("user_id")
        .agg(
            F.sum(F.when((F.col("event_type") == "product_view") & in_1h, 1).otherwise(0))
            .cast(LongType())
            .alias("total_views_1h"),
            F.sum(F.when((F.col("event_type") == "search_query") & in_1h, 1).otherwise(0))
            .cast(LongType())
            .alias("search_count_1h"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0))
            .cast(LongType())
            .alias("cart_add_count_24h"),
            F.sum(F.when(F.col("event_type") == "checkout_completed", 1).otherwise(0))
            .cast(LongType())
            .alias("total_orders_24h"),
            F.sum(
                F.when(
                    F.col("event_type") == "checkout_completed",
                    F.coalesce(F.col("total_amount"), F.lit(0).cast(DecimalType(18, 2))),
                ).otherwise(F.lit(0).cast(DecimalType(18, 2)))
            )
            .cast(DecimalType(18, 2))
            .alias("total_spend_24h"),
        )
        .withColumn("as_of_ts", as_of_ts_lit)
        .withColumn("as_of_date", as_of_date_lit)
    )
    direct_prod = windowed_df.filter(
        F.col("event_type").isin("product_view", "add_to_cart") & F.col("product_id").isNotNull()
    ).select(
        F.col("product_id"),
        F.col("event_id"),
        F.col("event_type"),
        F.col("event_ts_ms"),
        F.lit(0).cast(LongType()).alias("purchase_qty"),
        F.lit(0).cast(DecimalType(18, 2)).alias("purchase_revenue"),
    )

    checkout_items = (
        windowed_df.filter(F.col("event_type").isin("checkout_started", "checkout_completed"))
        .withColumn("parsed_items", F.from_json(F.col("items_json"), CHECKOUT_ITEM_SCHEMA))
        .select(
            F.col("event_id"),
            F.col("event_type"),
            F.col("event_ts_ms"),
            F.explode_outer("parsed_items").alias("item"),
        )
        .filter(F.col("item.product_id").isNotNull())
        .withColumn("qty_long", F.coalesce(F.trim(F.col("item.quantity")).cast(LongType()), F.lit(1)))
        .withColumn("up_dec", F.coalesce(F.trim(F.col("item.unit_price")).cast(DecimalType(18, 2)), F.lit(0)))
        .groupBy(F.col("item.product_id").alias("product_id"), "event_id", "event_type", "event_ts_ms")
        .agg(
            F.sum(F.when(F.col("event_type") == "checkout_completed", F.col("qty_long")).otherwise(0))
            .cast(LongType())
            .alias("purchase_qty"),
            F.sum(
                F.when(
                    F.col("event_type") == "checkout_completed",
                    (F.col("up_dec") * F.col("qty_long")).cast(DecimalType(18, 2)),
                ).otherwise(F.lit(0).cast(DecimalType(18, 2)))
            )
            .cast(DecimalType(18, 2))
            .alias("purchase_revenue"),
        )
    )

    prod_events = direct_prod.unionByName(checkout_items)
    p_in_1h = (F.col("event_ts_ms") >= F.lit(cutoff_1h_ms)) & (F.col("event_ts_ms") <= F.lit(as_of_ms))
    prod_df = (
        prod_events.groupBy("product_id")
        .agg(
            F.sum(F.when((F.col("event_type") == "product_view") & p_in_1h, 1).otherwise(0))
            .cast(LongType())
            .alias("view_count_1h"),
            F.sum(F.when((F.col("event_type") == "add_to_cart") & p_in_1h, 1).otherwise(0))
            .cast(LongType())
            .alias("cart_count_1h"),
            F.sum(
                F.when(
                    p_in_1h,
                    F.when(F.col("event_type") == "product_view", F.lit(1.0))
                    .when(F.col("event_type") == "add_to_cart", F.lit(3.0))
                    .when(F.col("event_type") == "checkout_started", F.lit(4.0))
                    .when(F.col("event_type") == "checkout_completed", F.lit(5.0))
                    .otherwise(F.lit(0.0)),
                ).otherwise(F.lit(0.0))
            ).alias("exact_trending_score_1h"),
            F.sum(F.when(F.col("event_type") == "product_view", 1).otherwise(0))
            .cast(LongType())
            .alias("view_count_24h"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0))
            .cast(LongType())
            .alias("cart_count_24h"),
            F.sum("purchase_qty").cast(LongType()).alias("purchase_units_24h"),
            F.sum("purchase_revenue").cast(DecimalType(18, 2)).alias("revenue_24h"),
        )
        .withColumn(
            "view_to_cart_rate_1h",
            F.when(
                F.col("view_count_1h") > 0,
                F.round(F.col("cart_count_1h").cast("double") / F.col("view_count_1h").cast("double"), 4),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("as_of_ts", as_of_ts_lit)
        .withColumn("as_of_date", as_of_date_lit)
    )
    return user_df, prod_df


def _write_offline_features(
    spark: SparkSession,
    config: EtlConfig,
    as_of_dt: datetime,
) -> tuple[int, int]:
    """Computes offline_user_features and offline_product_features for an exact UTC as_of timestamp."""
    as_of_date_val = as_of_dt.date()
    min_part_date = (as_of_dt - timedelta(days=1)).date()

    silver_df = _read_silver(spark, config.silver_dir, min_date=min_part_date, max_date=as_of_date_val)
    if silver_df is None:
        return 0, 0

    user_df, prod_df = offline_features(silver_df, as_of_dt)
    user_count = user_df.count()
    if user_count > 0:
        user_df.coalesce(1).write.mode("overwrite").partitionBy("as_of_date").parquet(
            str(config.gold_dir / "offline_user_features")
        )

    prod_count = prod_df.count()
    if prod_count > 0:
        prod_df.coalesce(1).write.mode("overwrite").partitionBy("as_of_date").parquet(
            str(config.gold_dir / "offline_product_features")
        )

    return user_count, prod_count


def run_silver_to_gold(spark: SparkSession, config: EtlConfig) -> SilverToGoldResult:
    """Executes Silver -> Gold batch aggregations for funnel and offline feature marts."""
    funnel_rows, funnel_dates = build_conversion_funnel_daily(
        spark,
        config,
        target_date_str=config.target_date,
    )

    fallback_day = config.target_date or (funnel_dates[-1] if funnel_dates else None)
    as_of_dt = parse_utc_timestamp(config.as_of_iso, fallback_date=fallback_day)
    user_rows, product_rows = _write_offline_features(spark, config, as_of_dt)

    return SilverToGoldResult(
        funnel_rows=funnel_rows,
        user_feature_rows=user_rows,
        product_feature_rows=product_rows,
        funnel_dates=funnel_dates,
        as_of_date=as_of_dt.date().isoformat(),
    )
