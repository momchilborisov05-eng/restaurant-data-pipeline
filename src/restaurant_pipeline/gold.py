"""Gold layer: a small star schema for daily site KPIs.

Dimensions: dim_site, dim_role, dim_date. Facts: fact_daily_site_kpis (one row per site
and business date) and fact_labour_by_role (one row per site, role and business date).
Facts are keyed by natural keys here; SQL Server assigns surrogate keys on load.

KPI definitions (all money in GBP, VAT inclusive):
- gross_sales: quantity x unit_price over closed sale orders;
- net_sales: gross_sales - discounts - refunds (voided orders count nowhere in sales);
- covers: guests on closed dine-in sale orders;
- labour_hours: paid hours (clock-out minus clock-in minus unpaid break, overlaps trimmed);
- labour_cost: paid hours x hourly rate (the shift's rate, else the role default);
- labour_cost_pct: labour_cost / net_sales x 100, NULL when net_sales is not positive;
- sales_per_labour_hour (SPLH): net_sales / labour_hours, NULL when there are no hours.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

MONEY_TOTAL = DecimalType(14, 2)
HOURS_TOTAL = DecimalType(10, 2)
PERCENT = DecimalType(9, 2)
RATIO = DecimalType(12, 2)
RATE = DecimalType(8, 2)

DAILY_MEASURES = (
    "order_count",
    "covers",
    "gross_sales",
    "discount_amount",
    "refund_amount",
    "net_sales",
    "void_count",
    "void_amount",
    "shift_count",
    "labour_hours",
    "labour_cost",
)
ROLE_MEASURES = ("shift_count", "employee_count", "labour_hours", "labour_cost")


@dataclass(frozen=True)
class GoldFacts:
    daily_site_kpis: DataFrame
    labour_by_role: DataFrame


def _sale_closed() -> Column:
    return (F.col("order_type") == "sale") & (F.col("status") == "closed")


def _sale_voided() -> Column:
    return (F.col("order_type") == "sale") & (F.col("status") == "voided")


def _refund() -> Column:
    return F.col("order_type") == "refund"


def _sum_when(condition: Column, value: str, dtype: DecimalType) -> Column:
    return F.coalesce(F.sum(F.when(condition, F.col(value))), F.lit(0)).cast(dtype)


def _count_when(condition: Column) -> Column:
    return F.sum(F.when(condition, F.lit(1)).otherwise(F.lit(0))).cast("int")


def safe_ratio(numerator: Column, denominator: Column, scale: int = 1) -> Column:
    """numerator x scale / denominator rounded to 2 decimals (half up); NULL if denominator <= 0."""
    scaled = numerator * F.lit(scale) if scale != 1 else numerator
    return F.when(denominator > 0, F.round(scaled / denominator, 2))


# ------------------------------------------------------------------------- dimensions
def build_dim_site(sites: DataFrame) -> DataFrame:
    return sites.select(
        "site_id",
        "site_name",
        "city",
        "region",
        F.col("seats").cast("smallint").alias("seats"),
        "opened_on",
    )


def build_dim_role(roles: DataFrame) -> DataFrame:
    return roles.select(
        "role_code",
        "role_name",
        "department",
        F.col("default_hourly_rate").cast(RATE).alias("default_hourly_rate"),
    )


def build_dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    """One row per calendar day. day_of_week is ISO (1 = Monday), iso_week is the ISO week."""
    days = spark.range(1).select(
        F.explode(F.sequence(F.lit(start), F.lit(end), F.expr("INTERVAL 1 DAY"))).alias("calendar_date")
    )
    day = F.col("calendar_date")
    iso_day = ((F.dayofweek(day) + 5) % 7 + 1).cast("tinyint")
    return days.select(
        F.date_format(day, "yyyyMMdd").cast("int").alias("date_key"),
        day.alias("calendar_date"),
        F.year(day).cast("smallint").alias("year"),
        F.quarter(day).cast("tinyint").alias("quarter"),
        F.month(day).cast("tinyint").alias("month"),
        F.date_format(day, "MMMM").alias("month_name"),
        F.dayofmonth(day).cast("tinyint").alias("day_of_month"),
        iso_day.alias("day_of_week"),
        F.date_format(day, "EEEE").alias("day_name"),
        F.weekofyear(day).cast("tinyint").alias("iso_week"),
        (iso_day >= 6).alias("is_weekend"),
    )


# ------------------------------------------------------------------------------ facts
def build_fact_daily_site_kpis(orders: DataFrame, lines: DataFrame, shifts: DataFrame) -> DataFrame:
    """Daily KPIs per site from silver orders, order lines and shifts of one or more dates."""
    keys = ["business_date", "site_id"]
    order_measures = orders.groupBy(*keys).agg(
        _count_when(_sale_closed()).alias("order_count"),
        F.coalesce(F.sum(F.when(_sale_closed(), F.col("covers"))), F.lit(0)).cast("int").alias("covers"),
        _count_when(_sale_voided()).alias("void_count"),
    )
    line_measures = lines.groupBy(*keys).agg(
        _sum_when(_sale_closed(), "gross_amount", MONEY_TOTAL).alias("gross_sales"),
        _sum_when(_sale_closed(), "discount_amount", MONEY_TOTAL).alias("discount_amount"),
        _sum_when(_refund(), "net_amount", MONEY_TOTAL).alias("refund_amount"),
        _sum_when(_sale_voided(), "net_amount", MONEY_TOTAL).alias("void_amount"),
    )
    labour = shifts.groupBy(*keys).agg(
        F.count("shift_id").cast("int").alias("shift_count"),
        F.sum("paid_hours").cast(HOURS_TOTAL).alias("labour_hours"),
        F.sum("labour_cost").cast(MONEY_TOTAL).alias("labour_cost"),
    )
    # A site can have sales but no shifts (or the reverse) when one export is missing,
    # so sales and labour are combined with a full outer join.
    sales = order_measures.join(line_measures, keys, "left")
    combined = sales.join(labour, keys, "full_outer")

    def zero(column: str, dtype: str | DecimalType) -> Column:
        return F.coalesce(F.col(column), F.lit(0)).cast(dtype).alias(column)

    measures = combined.select(
        *keys,
        zero("order_count", "int"),
        zero("covers", "int"),
        zero("gross_sales", MONEY_TOTAL),
        zero("discount_amount", MONEY_TOTAL),
        zero("refund_amount", MONEY_TOTAL),
        zero("void_count", "int"),
        zero("void_amount", MONEY_TOTAL),
        zero("shift_count", "int"),
        zero("labour_hours", HOURS_TOTAL),
        zero("labour_cost", MONEY_TOTAL),
    ).withColumn(
        "net_sales",
        (F.col("gross_sales") - F.col("discount_amount") - F.col("refund_amount")).cast(MONEY_TOTAL),
    )
    return measures.select(
        F.date_format("business_date", "yyyyMMdd").cast("int").alias("date_key"),
        *keys,
        *DAILY_MEASURES,
        safe_ratio(F.col("labour_cost"), F.col("net_sales"), scale=100)
        .cast(PERCENT)
        .alias("labour_cost_pct"),
        safe_ratio(F.col("net_sales"), F.col("labour_hours")).cast(RATIO).alias("sales_per_labour_hour"),
    )


def build_fact_labour_by_role(shifts: DataFrame) -> DataFrame:
    keys = ["business_date", "site_id", "role_code"]
    totals = shifts.groupBy(*keys).agg(
        F.count("shift_id").cast("int").alias("shift_count"),
        F.countDistinct("employee_id").cast("int").alias("employee_count"),
        F.sum("paid_hours").cast(HOURS_TOTAL).alias("labour_hours"),
        F.sum("labour_cost").cast(MONEY_TOTAL).alias("labour_cost"),
    )
    return totals.select(
        F.date_format("business_date", "yyyyMMdd").cast("int").alias("date_key"),
        *keys,
        *ROLE_MEASURES,
        safe_ratio(F.col("labour_cost"), F.col("labour_hours")).cast(RATE).alias("avg_hourly_rate"),
    )


def build_facts(orders: DataFrame, lines: DataFrame, shifts: DataFrame) -> GoldFacts:
    return GoldFacts(
        daily_site_kpis=build_fact_daily_site_kpis(orders, lines, shifts),
        labour_by_role=build_fact_labour_by_role(shifts),
    )
