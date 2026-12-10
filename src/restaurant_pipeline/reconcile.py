"""Check published data against sources that do not share the pipeline's code.

- gold vs the generator manifest: while it writes the landing files, the generator
  records what every site-day must total, in plain Python, independently of Spark;
- silver row counts and rejects (per date, entity and reason) vs the manifest;
- SQL Server vs gold: every row of the reporting view and of the labour-by-role fact,
  value by value.
"""

from __future__ import annotations

import json
from collections.abc import Hashable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from restaurant_pipeline.config import LakePaths
from restaurant_pipeline.gold import DAILY_MEASURES, ROLE_MEASURES
from restaurant_pipeline.lake import read_table

RATIOS = ("labour_cost_pct", "sales_per_labour_hour")
SILVER_ENTITIES = {"order": "orders", "order_line": "order_lines", "shift": "shifts"}

# Keyed rows: (business_date, site_id[, role_code]) -> {column: value}.
Rows = Mapping[Any, Mapping[str, Any]]


@dataclass
class Comparison:
    name: str
    compared: int
    mismatches: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not self.mismatches

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "compared": self.compared,
            "passed": self.passed,
            "mismatches": self.mismatches[:50],
        }


def normalise(value: Any) -> Decimal | int | None:
    """Make Spark, JSON and SQL Server values comparable (Decimal('1.50') == Decimal('1.5'))."""
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int | Decimal):
        return value
    return Decimal(str(value))


def _label(key: Hashable) -> str:
    parts = key if isinstance(key, tuple) else (key,)
    return "/".join(p.isoformat() if isinstance(p, date) else str(p) for p in parts)


def compare_rows(
    name: str, left: Rows, right: Rows, columns: Sequence[str], *, missing_as_zero: bool = False
) -> Comparison:
    """Compare two keyed row sets column by column.

    With ``missing_as_zero`` a key present on one side only is compared against zeros
    (a site-day with no activity may simply have no row); otherwise it is a mismatch.
    """
    zeros = dict.fromkeys(columns, 0)
    keys = sorted(set(left) | set(right), key=_label)
    result = Comparison(name=name, compared=len(keys))
    for key in keys:
        left_row, right_row = left.get(key), right.get(key)
        if left_row is None or right_row is None:
            if not missing_as_zero:
                side = "left" if right_row is None else "right"
                result.mismatches.append(f"{_label(key)}: row only on the {side} side")
                continue
            left_row, right_row = left_row or zeros, right_row or zeros
        for column in columns:
            if normalise(left_row.get(column)) != normalise(right_row.get(column)):
                result.mismatches.append(
                    f"{_label(key)} {column}: {left_row.get(column)} != {right_row.get(column)}"
                )
    return result


def totals(rows: Rows, columns: Iterable[str]) -> dict[str, Decimal | int]:
    sums: dict[str, Decimal | int] = {}
    for column in columns:
        values = [normalise(row.get(column)) for row in rows.values()]
        sums[column] = sum((v for v in values if v is not None), start=0)
    return sums


# ------------------------------------------------------------------------- manifest
def load_manifest(path: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return data


def manifest_daily(manifest: Mapping[str, Any]) -> dict[Hashable, dict[str, Any]]:
    rows: dict[Hashable, dict[str, Any]] = {}
    for day, sites in manifest["expected"]["daily_site_totals"].items():
        for site_id, measures in sites.items():
            rows[(date.fromisoformat(day), site_id)] = dict(measures)
    return rows


def manifest_counts(manifest: Mapping[str, Any]) -> dict[Hashable, dict[str, Any]]:
    """Expected accepted rows per (date, entity) and rejects per (date, entity, reason)."""
    rows: dict[Hashable, dict[str, Any]] = {}
    for day, expected in manifest["expected"]["by_date"].items():
        business_date = date.fromisoformat(day)
        for entity, count in expected["valid"].items():
            rows[(business_date, entity, "ACCEPTED")] = {"rows": count}
        for entity, reasons in expected["rejects"].items():
            for reason, count in reasons.items():
                rows[(business_date, entity, reason)] = {"rows": count}
    return rows


# ----------------------------------------------------------------------------- lake
def gold_daily(spark: SparkSession, lake: LakePaths) -> dict[Hashable, dict[str, Any]]:
    frame = read_table(spark, lake.gold("fact_daily_site_kpis"), "business_date")
    return {(row["business_date"], row["site_id"]): row.asDict() for row in frame.collect()}


def gold_labour_by_role(spark: SparkSession, lake: LakePaths) -> dict[Hashable, dict[str, Any]]:
    frame = read_table(spark, lake.gold("fact_labour_by_role"), "business_date")
    return {(row["business_date"], row["site_id"], row["role_code"]): row.asDict() for row in frame.collect()}


def silver_counts(spark: SparkSession, lake: LakePaths) -> dict[Hashable, dict[str, Any]]:
    rows: dict[Hashable, dict[str, Any]] = {}
    for entity, table in SILVER_ENTITIES.items():
        frame = read_table(spark, lake.silver(table), "business_date")
        for row in frame.groupBy("business_date").count().collect():
            rows[(row["business_date"], entity, "ACCEPTED")] = {"rows": int(row["count"])}
    rejects = read_table(spark, lake.silver("rejects"), "business_date")
    for row in rejects.groupBy("business_date", "entity", "reason_code").count().collect():
        rows[(row["business_date"], row["entity"], row["reason_code"])] = {"rows": int(row["count"])}
    return rows


def lake_inventory(spark: SparkSession, lake: LakePaths) -> dict[str, Any]:
    """Row counts of every lake table, rejects by entity and reason, and gold totals."""
    counts: dict[str, int] = {}
    for layer, tables in (
        ("bronze", ("pos_orders", "shifts", "sites", "roles")),
        ("silver", ("orders", "order_lines", "shifts", "rejects", "sites", "roles")),
        ("gold", ("dim_date", "dim_site", "dim_role", "fact_daily_site_kpis", "fact_labour_by_role")),
    ):
        for table in tables:
            path = getattr(lake, layer)(table)
            counts[f"{layer}.{table}"] = int(read_table(spark, path).count()) if path.exists() else 0
    rejects = read_table(spark, lake.silver("rejects"), "business_date")
    by_reason: dict[str, dict[str, int]] = {}
    for row in rejects.groupBy("entity", "reason_code").count().orderBy("entity", "reason_code").collect():
        by_reason.setdefault(row["entity"], {})[row["reason_code"]] = int(row["count"])
    daily = read_table(spark, lake.gold("fact_daily_site_kpis"), "business_date")
    dates = daily.agg(F.min("business_date").alias("first"), F.max("business_date").alias("last")).first()
    gold_totals = totals(gold_daily(spark, lake), DAILY_MEASURES)
    return {
        "rows": counts,
        "rejects": by_reason,
        "business_dates": {
            "first": dates["first"].isoformat() if dates and dates["first"] else None,
            "last": dates["last"].isoformat() if dates and dates["last"] else None,
            "count": daily.select("business_date").distinct().count(),
        },
        "gold_totals": {k: str(v) for k, v in gold_totals.items()},
    }


# ---------------------------------------------------------------------------- checks
def gold_vs_manifest(spark: SparkSession, lake: LakePaths, manifest: Mapping[str, Any]) -> Comparison:
    return compare_rows(
        "gold.fact_daily_site_kpis vs generator manifest",
        gold_daily(spark, lake),
        manifest_daily(manifest),
        DAILY_MEASURES,
        missing_as_zero=True,
    )


def silver_vs_manifest(spark: SparkSession, lake: LakePaths, manifest: Mapping[str, Any]) -> Comparison:
    return compare_rows(
        "silver rows and rejects by date/entity/reason vs generator manifest",
        silver_counts(spark, lake),
        manifest_counts(manifest),
        ["rows"],
        missing_as_zero=True,
    )


def sql_vs_gold(
    gold_daily_rows: Rows, gold_role_rows: Rows, sql_daily_rows: Rows, sql_role_rows: Rows
) -> list[Comparison]:
    return [
        compare_rows(
            "SQL dw.vw_site_daily_kpis vs gold.fact_daily_site_kpis",
            sql_daily_rows,
            gold_daily_rows,
            (*DAILY_MEASURES, *RATIOS),
        ),
        compare_rows(
            "SQL dw.fact_labour_by_role vs gold.fact_labour_by_role",
            sql_role_rows,
            gold_role_rows,
            (*ROLE_MEASURES, "avg_hourly_rate"),
        ),
    ]
