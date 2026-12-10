"""Reading and writing lake tables (Parquet folders, one sub-folder per partition)."""

from __future__ import annotations

import shutil
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def partition_dir(table: Path, column: str, value: date) -> Path:
    return table / f"{column}={value.isoformat()}"


def overwrite_partition(frame: DataFrame, table: Path, column: str, value: date, rows: int) -> None:
    """Replace one date partition of a table and leave every other partition untouched.

    The session runs with dynamic partition overwrite, so writing a frame that holds only
    ``value`` rewrites only that folder. A frame with no rows would write nothing and leave
    the previous run's files behind, so in that case the folder is removed instead.
    """
    if rows == 0:
        target = partition_dir(table, column, value)
        if target.exists():
            shutil.rmtree(target)
        return
    frame.write.mode("overwrite").partitionBy(column).parquet(str(table))


def overwrite_table(frame: DataFrame, table: Path) -> None:
    frame.write.mode("overwrite").parquet(str(table))


def read_table(spark: SparkSession, table: Path, partition_column: str | None = None) -> DataFrame:
    if not table.exists():
        raise FileNotFoundError(f"lake table {table} does not exist")
    frame = spark.read.parquet(str(table))
    if partition_column is not None:
        frame = frame.withColumn(partition_column, F.col(partition_column).cast("date"))
    return frame


def read_partition(spark: SparkSession, table: Path, column: str, value: date) -> DataFrame:
    return read_table(spark, table, column).filter(F.col(column) == F.lit(value))
