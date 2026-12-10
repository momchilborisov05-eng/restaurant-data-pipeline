"""SparkSession factory with the settings the pipeline relies on."""

from __future__ import annotations

from pyspark.sql import SparkSession

# Microsoft's JDBC driver, resolved from Maven Central only when a run loads SQL Server.
MSSQL_JDBC_PACKAGE = "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11"
MSSQL_JDBC_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


def build_spark(
    app_name: str = "restaurant-pipeline",
    *,
    master: str = "local[2]",
    shuffle_partitions: int = 4,
    with_jdbc: bool = False,
) -> SparkSession:
    """Create (or reuse) a local SparkSession.

    The settings are part of the pipeline's contract, not tuning:
    - session time zone UTC, so timestamps are never shifted by the machine's zone;
    - CORRECTED time parser, so an impossible timestamp such as 2026-11-31 becomes
      NULL (and is rejected) instead of raising or being rolled over leniently;
    - dynamic partition overwrite, so writing one business date replaces only that
      date's partition. This is what makes re-runs idempotent.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )
    if with_jdbc:
        builder = builder.config("spark.jars.packages", MSSQL_JDBC_PACKAGE)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
