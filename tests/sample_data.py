"""Small hand-written landing files and reference data for the Spark unit tests."""

from __future__ import annotations

import csv
import json
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from restaurant_pipeline.bronze import POS_ORDERS, SHIFTS, Feed, read_landing
from restaurant_pipeline.schemas import ROLE_RAW, SHIFT_FIELDS, SITE_RAW
from restaurant_pipeline.silver import build_silver_roles, build_silver_sites

DAY = date(2026, 11, 2)  # a Monday
NEXT_DAY = date(2026, 11, 3)


def line(line_no: Any, quantity: Any, unit_price: Any, discount: Any = "0.00") -> dict[str, Any]:
    return {
        "line_no": line_no,
        "item_id": "F001",
        "item_name": "Fish and chips",
        "category": "food",
        "quantity": quantity,
        "unit_price": unit_price,
        "discount_amount": discount,
    }


def order(order_id: str | None, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "order_id": order_id,
        "site_id": "S001",
        "order_type": "sale",
        "status": "closed",
        "channel": "dine_in",
        "opened_at": "2026-11-02T19:00:00",
        "closed_at": "2026-11-02T20:10:00",
        "covers": 2,
        "refund_of_order_id": None,
        "updated_at": "2026-11-02T20:10:00",
        "lines": [line(1, 2, "16.50"), line(2, 1, "6.20", "1.00")],
    }
    record.update(overrides)
    return record


def shift(
    shift_id: str | None, employee_id: str, clock_in: str, clock_out: str | None, **overrides: Any
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "shift_id": shift_id,
        "site_id": "S001",
        "employee_id": employee_id,
        "role_code": "SERVER",
        "clock_in": clock_in,
        "clock_out": clock_out,
        "break_minutes": "30",
        "hourly_rate": "12.00",
        "updated_at": clock_out or clock_in,
    }
    record.update(overrides)
    return record


def write_pos_file(root: Path, arrival: date, name: str, records: Sequence[dict[str, Any] | str]) -> Path:
    """Write a POS export; a str record is written as is (for malformed JSON)."""
    folder = root / "pos_orders" / f"arrival_date={arrival.isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for record in records:
            text = record if isinstance(record, str) else json.dumps(record, separators=(",", ":"))
            handle.write(text + "\n")
    return path


def write_shift_file(
    root: Path,
    arrival: date,
    name: str,
    records: Sequence[dict[str, Any]],
    raw_lines: Sequence[str] = (),
) -> Path:
    """Write a time-and-attendance CSV; raw_lines are appended as is (for malformed rows)."""
    folder = root / "shifts" / f"arrival_date={arrival.isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(SHIFT_FIELDS), lineterminator="\n")
        writer.writeheader()
        for record in records:
            writer.writerow({k: ("" if v is None else v) for k, v in record.items()})
        for raw in raw_lines:
            handle.write(raw + "\n")
    return path


def to_bronze(spark: SparkSession, feed: Feed, files: Sequence[Path], table: Path) -> DataFrame:
    """Land files in a bronze Parquet table and read it back, as the pipeline does."""
    read_landing(spark, feed, list(files)).write.mode("overwrite").parquet(str(table))
    return spark.read.parquet(str(table))


def bronze_orders(spark: SparkSession, files: Sequence[Path], table: Path) -> DataFrame:
    return to_bronze(spark, POS_ORDERS, files, table)


def bronze_shifts(spark: SparkSession, files: Sequence[Path], table: Path) -> DataFrame:
    return to_bronze(spark, SHIFTS, files, table)


def silver_sites(spark: SparkSession) -> DataFrame:
    rows = [
        ("S001", "Harbour Kitchen", "London", "London", "120", "2019-03-01"),
        ("S002", "The Copper Pot", "Manchester", "North West", "90", "2020-06-15"),
    ]
    return build_silver_sites(spark.createDataFrame(rows, SITE_RAW))


def silver_roles(spark: SparkSession) -> DataFrame:
    rows = [
        ("SERVER", "Server", "front_of_house", "12.75"),
        ("CHEF", "Chef", "back_of_house", "16.50"),
    ]
    return build_silver_roles(spark.createDataFrame(rows, ROLE_RAW))
