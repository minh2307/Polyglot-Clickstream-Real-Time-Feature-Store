"""SparkSession factory tuned for UTC correctness, dynamic partition overwrite, and bounded RAM."""

from pathlib import Path
from typing import Optional
from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "clickstream-spark-etl",
    master: str = "local[4]",
    driver_memory: str = "768m",
    shuffle_partitions: int = 2,
    extra_conf: Optional[dict[str, str]] = None,
) -> SparkSession:
    """Builds a SparkSession with UTC timezone, dynamic partition overwrite, and constrained footprint."""
    java_options = "-XX:+TieredCompilation -XX:TieredStopAtLevel=1"
    archive = Path("/opt/spark-cds/spark-etl.jsa")
    if archive.is_file():
        java_options += f" -Xshare:auto -XX:SharedArchiveFile={archive} -Xlog:cds*=warning:stderr"
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        # These short local batches finish before optimizing C2 compilation pays for itself.
        .config("spark.driver.extraJavaOptions", java_options)
        .config("spark.executor.extraJavaOptions", java_options)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.default.parallelism", str(shuffle_partitions))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        # shortcut: whole-stage generation is disabled for short local batches, re-enable for sustained large workloads.
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.sql.iceberg.planning.preserve-data-grouping", "true")
    )
    if extra_conf:
        for k, v in extra_conf.items():
            builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
