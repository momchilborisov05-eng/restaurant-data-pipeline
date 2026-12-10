"""Explicit schemas for every source feed.

Bronze keeps every source field as a string. A bad value (a price of "abc", a date
of "2026-11-31") must never stop ingestion; it is typed and judged in silver, where a
failure becomes a reject row with a reason code instead of a crash or a silent NULL.
"""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CORRUPT_RECORD = "_corrupt_record"


def _strings(*names: str) -> list[StructField]:
    return [StructField(name, StringType(), True) for name in names]


ORDER_LINE_FIELDS = (
    "line_no",
    "item_id",
    "item_name",
    "category",
    "quantity",
    "unit_price",
    "discount_amount",
)
ORDER_LINE_RAW = StructType(_strings(*ORDER_LINE_FIELDS))

ORDER_FIELDS = (
    "order_id",
    "site_id",
    "order_type",
    "status",
    "channel",
    "opened_at",
    "closed_at",
    "covers",
    "refund_of_order_id",
    "updated_at",
)

# POS export: one JSON object per line, order lines nested in an array.
POS_ORDER_RAW = StructType(
    [
        *_strings(*ORDER_FIELDS),
        StructField("lines", ArrayType(ORDER_LINE_RAW, True), True),
        StructField(CORRUPT_RECORD, StringType(), True),
    ]
)

SHIFT_FIELDS = (
    "shift_id",
    "site_id",
    "employee_id",
    "role_code",
    "clock_in",
    "clock_out",
    "break_minutes",
    "hourly_rate",
    "updated_at",
)

# Time-and-attendance export: CSV with a header row.
SHIFT_RAW = StructType([*_strings(*SHIFT_FIELDS), StructField(CORRUPT_RECORD, StringType(), True)])

SITE_FIELDS = ("site_id", "site_name", "city", "region", "seats", "opened_on")
SITE_RAW = StructType(_strings(*SITE_FIELDS))

ROLE_FIELDS = ("role_code", "role_name", "department", "default_hourly_rate")
ROLE_RAW = StructType(_strings(*ROLE_FIELDS))

# Columns bronze adds to every source record.
INGESTION_METADATA = StructType(
    [
        StructField("_source_file", StringType(), True),
        StructField("_file_business_date", DateType(), True),
        StructField("_ingested_at", TimestampType(), True),
        StructField("_record_hash", StringType(), True),
        StructField("arrival_date", DateType(), True),
    ]
)

BRONZE_POS_ORDERS = StructType(POS_ORDER_RAW.fields + INGESTION_METADATA.fields)
BRONZE_SHIFTS = StructType(SHIFT_RAW.fields + INGESTION_METADATA.fields)

REJECTS = StructType(
    [
        StructField("business_date", DateType(), False),
        StructField("entity", StringType(), False),
        StructField("record_key", StringType(), True),
        StructField("reason_code", StringType(), False),
        StructField("reason_detail", StringType(), True),
        StructField("source_file", StringType(), True),
        StructField("arrival_date", DateType(), True),
        StructField("raw_record", StringType(), True),
    ]
)
