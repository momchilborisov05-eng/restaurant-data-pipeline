"""Bronze layer: land source files as they are, plus ingestion metadata.

Bronze keeps every record, good or bad, exactly as the source sent it (all fields as
strings, malformed rows in ``_corrupt_record``). It adds where each record came from
and when it was loaded:

- ``_source_file``: file name in the landing zone;
- ``_file_business_date``: trading date in the file name, used to file a reject when
  the record's own timestamp is unreadable;
- ``_ingested_at``: load time;
- ``_record_hash``: SHA-256 of the record content, the last tie-breaker in silver
  de-duplication;
- ``arrival_date``: the landing folder the file arrived in (the partition column).

Each landing folder ``arrival_date=YYYY-MM-DD`` becomes one bronze partition.
Re-ingesting a folder replaces that partition, so bronze loads are idempotent.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from restaurant_pipeline.config import LakePaths, LandingPaths
from restaurant_pipeline.schemas import CORRUPT_RECORD, POS_ORDER_RAW, ROLE_RAW, SHIFT_RAW, SITE_RAW
from restaurant_pipeline.silver import order_attributed_date, shift_attributed_date

# pos_orders_S001_2026-11-02.jsonl, pos_orders_S001_2026-11-02_late.jsonl, shifts_S001_2026-11-02.csv
FILE_DATE_PATTERN = r"_(\d{4}-\d{2}-\d{2})(_[a-z]+)?\.(jsonl|csv)$"
ARRIVAL_DIR = re.compile(r"^arrival_date=(\d{4}-\d{2}-\d{2})$")


@dataclass(frozen=True)
class Feed:
    name: str
    extension: str
    schema: StructType


POS_ORDERS = Feed("pos_orders", "jsonl", POS_ORDER_RAW)
SHIFTS = Feed("shifts", "csv", SHIFT_RAW)
FEEDS = (POS_ORDERS, SHIFTS)


@dataclass(frozen=True)
class BronzeTables:
    pos_orders: DataFrame
    shifts: DataFrame
    sites: DataFrame
    roles: DataFrame


@dataclass
class IngestResult:
    files: dict[str, int] = field(default_factory=dict)
    rows: dict[str, int] = field(default_factory=dict)
    arrival_dates: list[date] = field(default_factory=list)
    # Business dates the ingested records belong to: the dates that need (re)processing.
    business_dates: list[date] = field(default_factory=list)


def arrival_folders(
    landing: LandingPaths,
    feed: str,
    *,
    arrival_date: date | None = None,
    arrivals_through: date | None = None,
) -> dict[date, Path]:
    """Landing folders of a feed by arrival date, optionally one date or everything up to a date."""
    root = landing.feed(feed)
    folders: dict[date, Path] = {}
    if not root.exists():
        return folders
    for child in sorted(root.iterdir()):
        match = ARRIVAL_DIR.match(child.name)
        if not match or not child.is_dir():
            continue
        arrived = date.fromisoformat(match.group(1))
        if arrival_date is not None and arrived != arrival_date:
            continue
        if arrivals_through is not None and arrived > arrivals_through:
            continue
        folders[arrived] = child
    return folders


def with_ingestion_metadata(raw: DataFrame, schema: StructType) -> DataFrame:
    """Add bronze metadata columns to records read from landing files."""
    fields = [f.name for f in schema.fields]
    file_name = F.col("_metadata.file_name")
    file_path = F.col("_metadata.file_path")
    return raw.select(
        *fields,
        file_name.alias("_source_file"),
        F.to_date(F.regexp_extract(file_name, FILE_DATE_PATTERN, 1), "yyyy-MM-dd").alias(
            "_file_business_date"
        ),
        F.current_timestamp().alias("_ingested_at"),
        F.sha2(F.to_json(F.struct(*fields)), 256).alias("_record_hash"),
        F.to_date(F.regexp_extract(file_path, r"arrival_date=(\d{4}-\d{2}-\d{2})", 1), "yyyy-MM-dd").alias(
            "arrival_date"
        ),
    )


def read_landing(spark: SparkSession, feed: Feed, files: list[Path]) -> DataFrame:
    """Read landing files of one feed with an explicit all-string schema, keeping bad rows."""
    reader = (
        spark.read.schema(feed.schema)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_RECORD)
    )
    paths = [str(path) for path in files]
    if feed.extension == "jsonl":
        return with_ingestion_metadata(reader.json(paths), feed.schema)
    return with_ingestion_metadata(reader.option("header", True).csv(paths), feed.schema)


def read_reference(spark: SparkSession, path: Path, schema: StructType) -> DataFrame:
    raw = spark.read.schema(schema).option("header", True).csv(str(path))
    return raw.select(
        *[f.name for f in schema.fields],
        F.col("_metadata.file_name").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )


def ingest(
    spark: SparkSession,
    landing: LandingPaths,
    lake: LakePaths,
    *,
    arrival_date: date | None = None,
    arrivals_through: date | None = None,
) -> IngestResult:
    """Copy landing files into bronze, one partition per arrival folder.

    With ``arrival_date`` only that folder is ingested (the daily incremental run);
    otherwise every folder up to ``arrivals_through`` (or all of them).
    Reference data (sites, roles) is a full snapshot and replaced on every run.
    """
    result = IngestResult()
    business_dates: set[date] = set()
    arrivals: set[date] = set()
    for feed in FEEDS:
        folders = arrival_folders(
            landing, feed.name, arrival_date=arrival_date, arrivals_through=arrivals_through
        )
        files = [path for folder in folders.values() for path in sorted(folder.glob(f"*.{feed.extension}"))]
        result.files[feed.name] = len(files)
        if not files:
            result.rows[feed.name] = 0
            continue
        arrivals.update(folders)
        frame = read_landing(spark, feed, files)
        frame.write.mode("overwrite").partitionBy("arrival_date").parquet(str(lake.bronze(feed.name)))

        written = read_feed(spark, lake, feed.name).filter(F.col("arrival_date").isin(sorted(folders)))
        attributed = order_attributed_date() if feed is POS_ORDERS else shift_attributed_date()
        stats = written.agg(F.count(F.lit(1)).alias("rows"), F.collect_set(attributed).alias("dates")).first()
        assert stats is not None
        result.rows[feed.name] = int(stats["rows"])
        business_dates.update(d for d in stats["dates"] if d is not None)

    for name, schema in (("sites", SITE_RAW), ("roles", ROLE_RAW)):
        path = landing.reference / f"{name}.csv"
        if not path.exists():
            raise FileNotFoundError(f"reference file {path} is missing")
        reference = read_reference(spark, path, schema)
        reference.write.mode("overwrite").parquet(str(lake.bronze(name)))
        result.files[name] = 1
        result.rows[name] = spark.read.parquet(str(lake.bronze(name))).count()

    result.arrival_dates = sorted(arrivals)
    result.business_dates = sorted(business_dates)
    return result


def read_feed(spark: SparkSession, lake: LakePaths, name: str) -> DataFrame:
    """Read a bronze feed table, with the partition column typed explicitly."""
    path = lake.bronze(name)
    if not path.exists():
        raise FileNotFoundError(f"bronze table {path} does not exist; ingest landing files first")
    return spark.read.parquet(str(path)).withColumn("arrival_date", F.col("arrival_date").cast("date"))


def load_bronze(spark: SparkSession, lake: LakePaths) -> BronzeTables:
    return BronzeTables(
        pos_orders=read_feed(spark, lake, POS_ORDERS.name),
        shifts=read_feed(spark, lake, SHIFTS.name),
        sites=spark.read.parquet(str(lake.bronze("sites"))),
        roles=spark.read.parquet(str(lake.bronze("roles"))),
    )
