"""Bronze JSONL -> Silver Parquet PySpark ETL with DQ Quarantine, Deduplication & Late-Event Merge."""

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import shutil
from typing import Optional
import uuid

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from .config import EtlConfig

VALID_EVENT_TYPES = (
    "product_view",
    "search_query",
    "filter_applied",
    "add_to_cart",
    "remove_from_cart",
    "checkout_started",
    "checkout_completed",
    "cart_abandon",
)

DECIMAL_RE = r"^[+-]?[0-9]+(\.[0-9]+)?$"
INT_RE = r"^[+-]?[0-9]+$"

ITEM_STRUCT = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("unit_price", StringType(), True),
    ]
)

BRONZE_RECORD_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("schema_version", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("source", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_timestamp", StringType(), True),
        StructField("ingested_at", StringType(), True),
        StructField(
            "payload",
            StructType(
                [
                    StructField("product_id", StringType(), True),
                    StructField("category", StringType(), True),
                    StructField("brand", StringType(), True),
                    StructField("referrer_product_id", StringType(), True),
                    StructField("price", StringType(), True),
                    StructField("currency", StringType(), True),
                    StructField("quantity", StringType(), True),
                    StructField("unit_price", StringType(), True),
                    StructField("cart_value", StringType(), True),
                    StructField("total_amount", StringType(), True),
                    StructField("item_count", StringType(), True),
                    StructField("order_id", StringType(), True),
                    StructField("payment_method", StringType(), True),
                    StructField("keyword", StringType(), True),
                    StructField("result_count", StringType(), True),
                    StructField("sort_by", StringType(), True),
                    StructField("filters", MapType(StringType(), StringType()), True),
                    StructField("items", ArrayType(ITEM_STRUCT), True),
                    StructField("abandoned_items", ArrayType(ITEM_STRUCT), True),
                    StructField("idle_duration_sec", StringType(), True),
                    StructField("cart_cycle", StringType(), True),
                    StructField("abandon_reason", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "context",
            StructType(
                [
                    StructField(
                        "device",
                        StructType(
                            [
                                StructField("type", StringType(), True),
                                StructField("os", StringType(), True),
                            ]
                        ),
                        True,
                    ),
                    StructField(
                        "utm",
                        StructType(
                            [
                                StructField("source", StringType(), True),
                                StructField("campaign", StringType(), True),
                            ]
                        ),
                        True,
                    ),
                    StructField("page_path", StringType(), True),
                    StructField("ip_hash", StringType(), True),
                ]
            ),
            True,
        ),
    ]
)


@dataclass(frozen=True)
class BronzeToSilverResult:
    """Summary metrics produced by one Bronze -> Silver execution."""

    input_files: int
    raw_rows: int
    valid_rows_deduped: int
    quarantined_rows: int
    written_event_dates: list[str]


def _discover_bronze_files(bronze_dir: Path, ingest_date: Optional[str]) -> list[str]:
    if not bronze_dir.exists():
        return []
    if ingest_date:
        target = bronze_dir / f"ingest_date={ingest_date}"
        if not target.exists():
            return []
        return [str(p) for p in sorted(target.glob("*.jsonl")) if p.is_file() and p.stat().st_size > 0]
    files: list[str] = []
    for partition in sorted(bronze_dir.glob("ingest_date=*")):
        if partition.is_dir():
            files.extend(
                str(p) for p in sorted(partition.glob("*.jsonl")) if p.is_file() and p.stat().st_size > 0
            )
    return files


def _is_non_blank(c: Column) -> Column:
    return c.isNotNull() & (F.length(F.trim(c)) > 0)


def _valid_money_or_null(c: Column) -> Column:
    return c.isNull() | (
        F.trim(c).rlike(DECIMAL_RE)
        & F.trim(c).cast(DecimalType(18, 2)).isNotNull()
        & (F.trim(c).cast(DecimalType(18, 2)) >= F.lit(0))
    )


def _valid_int_min_or_null(c: Column, min_val: int) -> Column:
    return c.isNull() | (
        F.trim(c).rlike(INT_RE)
        & F.trim(c).cast("bigint").isNotNull()
        & (F.trim(c).cast("bigint") >= F.lit(min_val))
    )


def _cast_money(c: Column) -> Column:
    return F.when(
        c.isNotNull() & F.trim(c).rlike(DECIMAL_RE),
        F.trim(c).cast(DecimalType(18, 2)),
    ).otherwise(F.lit(None).cast(DecimalType(18, 2)))


def _cast_int(c: Column) -> Column:
    return F.when(
        c.isNotNull() & F.trim(c).rlike(INT_RE),
        F.trim(c).cast("int"),
    ).otherwise(F.lit(None).cast("int"))


def _cast_bigint(c: Column) -> Column:
    return F.when(
        c.isNotNull() & F.trim(c).rlike(INT_RE),
        F.trim(c).cast("bigint"),
    ).otherwise(F.lit(None).cast("bigint"))


def _items_valid(arr_col: Column) -> Column:
    return (
        arr_col.isNotNull()
        & (F.size(arr_col) >= 1)
        & F.forall(
            arr_col,
            lambda it: (
                _is_non_blank(it.getField("product_id"))
                & it.getField("quantity").isNotNull()
                & F.trim(it.getField("quantity")).rlike(INT_RE)
                & (F.trim(it.getField("quantity")).cast("bigint") >= F.lit(1))
                & it.getField("unit_price").isNotNull()
                & F.trim(it.getField("unit_price")).rlike(DECIMAL_RE)
                & F.trim(it.getField("unit_price")).cast(DecimalType(18, 2)).isNotNull()
                & (F.trim(it.getField("unit_price")).cast(DecimalType(18, 2)) >= F.lit(0))
            ),
        )
    )


def _deduplicate_silver(df: DataFrame) -> DataFrame:
    win = Window.partitionBy("event_id").orderBy(
        F.col("ingested_at").desc(),
        F.col("ingest_date").desc(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def normalize_silver(raw_df: DataFrame, late_threshold_ms: int, *provenance: str, validated: bool = False) -> DataFrame:
    # Iceberg staging has already validated and canonicalized every numeric value with its contract.
    money = (lambda column: column.cast(DecimalType(18, 2))) if validated else _cast_money
    integer = (lambda column: column.cast("int")) if validated else _cast_int
    bigint = (lambda column: column.cast("bigint")) if validated else _cast_bigint
    p = F.col("doc.payload")
    ctx = F.col("doc.context")
    et = F.col("doc.event_type")
    event_ts = F.to_timestamp(F.col("doc.event_timestamp"))
    ingested_ts = F.to_timestamp(F.col("doc.ingested_at"))
    normalized_items = F.coalesce(p.getField("items"), p.getField("abandoned_items"))
    return raw_df.select(
        F.trim(F.col("doc.event_id")).alias("event_id"),
        F.coalesce(F.col("doc.schema_version"), F.lit("1.0")).alias("schema_version"),
        et.alias("event_type"),
        F.coalesce(F.col("doc.source"), F.lit("unknown")).alias("source"),
        F.trim(F.col("doc.user_id")).alias("user_id"),
        F.trim(F.col("doc.session_id")).alias("session_id"),
        event_ts.alias("event_timestamp"),
        ingested_ts.alias("ingested_at"),
        F.to_date(F.col("ingest_date_str")).alias("ingest_date"),
        ((F.unix_millis(ingested_ts) - F.unix_millis(event_ts)) if validated else (
            (F.unix_micros(ingested_ts) / F.lit(1000)).cast("bigint")
            - (F.unix_micros(event_ts) / F.lit(1000)).cast("bigint")
        )).alias("ingestion_lag_ms"),
        F.lit(False).alias("is_late_event"),
        p.getField("product_id").alias("product_id"),
        p.getField("category").alias("category"),
        p.getField("brand").alias("brand"),
        p.getField("referrer_product_id").alias("referrer_product_id"),
        money(p.getField("price")).alias("price"),
        money(p.getField("unit_price")).alias("unit_price"),
        integer(p.getField("quantity")).alias("quantity"),
        money(p.getField("cart_value")).alias("cart_value"),
        money(p.getField("total_amount")).alias("total_amount"),
        integer(p.getField("item_count")).alias("item_count"),
        p.getField("currency").alias("currency"),
        p.getField("order_id").alias("order_id"),
        p.getField("payment_method").alias("payment_method"),
        F.nullif(F.trim(F.lower(p.getField("keyword"))), F.lit("")).alias("search_keyword"),
        integer(p.getField("result_count")).alias("result_count"),
        p.getField("sort_by").alias("sort_by"),
        F.when(p.getField("filters").isNotNull(), F.to_json(p.getField("filters"))).alias("filters_json"),
        F.when(normalized_items.isNotNull(), F.to_json(normalized_items)).alias("items_json"),
        bigint(p.getField("idle_duration_sec")).alias("idle_duration_sec"),
        integer(p.getField("cart_cycle")).alias("cart_cycle"),
        p.getField("abandon_reason").alias("abandon_reason"),
        ctx.getField("device").getField("type").alias("device_type"),
        ctx.getField("device").getField("os").alias("device_os"),
        ctx.getField("utm").getField("source").alias("utm_source"),
        ctx.getField("utm").getField("campaign").alias("utm_campaign"),
        ctx.getField("page_path").alias("page_path"),
        F.to_date(event_ts).alias("event_date"),
        *provenance,
    ).withColumn("is_late_event", F.col("ingestion_lag_ms") > F.lit(late_threshold_ms))



def run_bronze_to_silver(spark: SparkSession, config: EtlConfig) -> BronzeToSilverResult:
    """Reads Bronze JSONL files, routes DQ failures to Quarantine, deduplicates, and writes Silver Parquet."""
    bronze_files = _discover_bronze_files(config.bronze_dir, config.ingest_date)
    if not bronze_files:
        return BronzeToSilverResult(0, 0, 0, 0, [])

    today_utc = datetime.now(timezone.utc).date().isoformat()
    raw_df = (
        spark.read.text(bronze_files)
        .filter(_is_non_blank(F.col("value")))
        .withColumn("raw_json", F.col("value"))
        .withColumn(
            "ingest_date_str",
            F.coalesce(
                F.nullif(
                    F.regexp_extract(F.input_file_name(), r"ingest_date=(\d{4}-\d{2}-\d{2})", 1),
                    F.lit(""),
                ),
                F.lit(today_utc),
            ),
        )
        .withColumn("doc", F.from_json(F.col("raw_json"), BRONZE_RECORD_SCHEMA))
    )

    raw_count = raw_df.count()
    if raw_count == 0:
        return BronzeToSilverResult(len(bronze_files), 0, 0, 0, [])

    p = F.col("doc.payload")
    et = F.col("doc.event_type")
    event_ts = F.to_timestamp(F.col("doc.event_timestamp"))
    ingested_ts = F.to_timestamp(F.col("doc.ingested_at"))

    envelope_valid = (
        F.col("doc").isNotNull()
        & _is_non_blank(F.col("doc.event_id"))
        & et.isin(*VALID_EVENT_TYPES)
        & _is_non_blank(F.col("doc.user_id"))
        & _is_non_blank(F.col("doc.session_id"))
        & event_ts.isNotNull()
        & ingested_ts.isNotNull()
        & p.isNotNull()
    )

    money_and_nums_valid = (
        _valid_money_or_null(p.getField("price"))
        & _valid_money_or_null(p.getField("unit_price"))
        & _valid_money_or_null(p.getField("cart_value"))
        & _valid_money_or_null(p.getField("total_amount"))
        & _valid_int_min_or_null(p.getField("quantity"), 1)
        & _valid_int_min_or_null(p.getField("result_count"), 0)
        & _valid_int_min_or_null(p.getField("item_count"), 1)
        & _valid_int_min_or_null(p.getField("idle_duration_sec"), 0)
        & _valid_int_min_or_null(p.getField("cart_cycle"), 1)
    )

    payload_type_valid = (
        F.when(
            et == "product_view",
            _is_non_blank(p.getField("product_id")) & p.getField("price").isNotNull(),
        )
        .when(
            et == "add_to_cart",
            _is_non_blank(p.getField("product_id"))
            & p.getField("quantity").isNotNull()
            & p.getField("unit_price").isNotNull(),
        )
        .when(
            et == "remove_from_cart",
            _is_non_blank(p.getField("product_id")) & p.getField("quantity").isNotNull(),
        )
        .when(et == "search_query", _is_non_blank(p.getField("keyword")))
        .when(et == "filter_applied", p.getField("filters").isNotNull() & (F.size(p.getField("filters")) >= 1))
        .when(
            et == "checkout_started",
            p.getField("cart_value").isNotNull() & _items_valid(p.getField("items")),
        )
        .when(
            et == "checkout_completed",
            _is_non_blank(p.getField("order_id"))
            & p.getField("total_amount").isNotNull()
            & _items_valid(p.getField("items")),
        )
        .when(
            et == "cart_abandon",
            p.getField("cart_value").isNotNull() & _items_valid(p.getField("abandoned_items")),
        )
        .otherwise(F.lit(False))
    )

    is_malformed_json = F.col("doc").isNull() | (
        F.col("doc.event_id").isNull()
        & F.col("doc.event_type").isNull()
        & F.col("doc.user_id").isNull()
        & F.col("doc.session_id").isNull()
        & F.col("doc.event_timestamp").isNull()
        & p.isNull()
    )

    dq_reason = (
        F.when(is_malformed_json, F.lit("MALFORMED_JSON"))
        .when(~_is_non_blank(F.col("doc.event_id")), F.lit("MISSING_EVENT_ID"))
        .when(~et.isin(*VALID_EVENT_TYPES), F.lit("INVALID_EVENT_TYPE"))
        .when(~_is_non_blank(F.col("doc.user_id")) | ~_is_non_blank(F.col("doc.session_id")), F.lit("MISSING_IDENTITY"))
        .when(event_ts.isNull() | ingested_ts.isNull(), F.lit("INVALID_TIMESTAMP"))
        .when(p.isNull(), F.lit("MISSING_PAYLOAD"))
        .when(~money_and_nums_valid, F.lit("INVALID_NUMERIC_OR_MONETARY_FIELD"))
        .when(~payload_type_valid, F.lit("INVALID_PAYLOAD_CONTRACT"))
        .otherwise(F.lit(None).cast(StringType()))
    )

    classified_df = raw_df.withColumn("_dq_reason", dq_reason)
    quarantine_df = classified_df.filter(F.col("_dq_reason").isNotNull())
    valid_raw_df = classified_df.filter(F.col("_dq_reason").isNull() & envelope_valid)

    quarantine_count = quarantine_df.count()
    if quarantine_count > 0:
        quarantine_out = quarantine_df.select(
            F.col("ingest_date_str").alias("ingest_date"),
            F.col("_dq_reason").alias("quarantine_reason"),
            F.col("doc.event_id").alias("event_id"),
            F.col("doc.event_type").alias("event_type"),
            F.col("raw_json"),
            F.current_timestamp().alias("quarantined_at"),
        ).repartition("ingest_date")
        quarantine_out.write.mode("overwrite").partitionBy("ingest_date").parquet(str(config.quarantine_dir))

    silver_new = normalize_silver(valid_raw_df, config.late_threshold_ms)

    dedup_new = _deduplicate_silver(silver_new)
    affected_dates = sorted(
        row[0].isoformat() for row in dedup_new.select("event_date").distinct().collect() if row[0] is not None
    )
    if not affected_dates:
        return BronzeToSilverResult(len(bronze_files), raw_count, 0, quarantine_count, [])

    staging_dir: Optional[Path] = None
    try:
        df_to_write = dedup_new
        if config.ingest_date is not None and config.silver_dir.exists():
            existing_parts = [
                str(config.silver_dir / f"event_date={d}")
                for d in affected_dates
                if (config.silver_dir / f"event_date={d}").exists()
            ]
            if existing_parts:
                # Stage existing impacted partitions before dynamic overwrite to prevent read-after-delete.
                staging_dir = config.tmp_dir / f"silver_existing_{uuid.uuid4().hex}"
                staging_dir.mkdir(parents=True, exist_ok=True)
                existing_df = spark.read.option("basePath", str(config.silver_dir)).parquet(*existing_parts)
                existing_df.write.mode("overwrite").parquet(str(staging_dir))
                staged_df = spark.read.parquet(str(staging_dir)).select(dedup_new.columns)
                df_to_write = _deduplicate_silver(staged_df.unionByName(dedup_new))

        final_count = df_to_write.count()
        df_to_write.repartition("event_date").write.mode("overwrite").partitionBy("event_date").parquet(
            str(config.silver_dir)
        )
    finally:
        if staging_dir and staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)

    return BronzeToSilverResult(
        input_files=len(bronze_files),
        raw_rows=raw_count,
        valid_rows_deduped=final_count,
        quarantined_rows=quarantine_count,
        written_event_dates=affected_dates,
    )
