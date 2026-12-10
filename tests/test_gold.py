from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from restaurant_pipeline.gold import build_dim_date, build_facts
from restaurant_pipeline.silver import build_silver_orders, build_silver_shifts
from sample_data import (
    DAY,
    NEXT_DAY,
    bronze_orders,
    bronze_shifts,
    line,
    order,
    shift,
    silver_roles,
    silver_sites,
    write_pos_file,
    write_shift_file,
)


@pytest.fixture
def facts(
    spark: SparkSession, tmp_path: Path
) -> tuple[dict[str, dict[str, Any]], dict[tuple[str, str], Any]]:
    pos = write_pos_file(
        tmp_path / "landing",
        NEXT_DAY,
        "pos_orders_S001_2026-11-02.jsonl",
        [
            order("O1", covers=2, lines=[line(1, 10, "16.50"), line(2, 1, "6.20", "1.00")]),
            order(
                "R1",
                order_type="refund",
                covers=0,
                refund_of_order_id="O1",
                lines=[line(1, 1, "6.20")],
            ),
            order("V1", status="voided", covers=3, lines=[line(1, 2, "10.00")]),
        ],
    )
    end = "2026-11-02T14:30:00"
    shifts_file = write_shift_file(
        tmp_path / "landing",
        NEXT_DAY,
        "shifts_S001_2026-11-02.csv",
        [
            shift("SH1", "E1", "2026-11-02T10:00:00", end),
            shift(
                "SH2", "E2", "2026-11-02T12:00:00", "2026-11-02T18:30:00", role_code="CHEF", hourly_rate=""
            ),
            shift("SH3", "E3", "2026-11-02T10:00:00", end, site_id="S002"),
        ],
    )
    sites, roles = silver_sites(spark), silver_roles(spark)
    orders = build_silver_orders(bronze_orders(spark, [pos], tmp_path / "bronze_pos"), sites, DAY)
    shifts = build_silver_shifts(
        bronze_shifts(spark, [shifts_file], tmp_path / "bronze_shifts"), sites, roles, DAY
    )
    gold = build_facts(orders.orders, orders.lines, shifts.shifts)
    daily = {r["site_id"]: r.asDict() for r in gold.daily_site_kpis.collect()}
    by_role = {(r["site_id"], r["role_code"]): r.asDict() for r in gold.labour_by_role.collect()}
    return daily, by_role


def test_daily_site_kpis(facts: tuple[dict[str, dict[str, Any]], Any]) -> None:
    daily, _ = facts
    s001 = daily["S001"]
    assert s001["date_key"] == 20261102
    assert s001["business_date"] == DAY
    assert {k: s001[k] for k in ("order_count", "covers", "void_count", "shift_count")} == {
        "order_count": 1,
        "covers": 2,
        "void_count": 1,
        "shift_count": 2,
    }
    assert s001["gross_sales"] == Decimal("171.20")  # 10 x 16.50 + 6.20
    assert s001["discount_amount"] == Decimal("1.00")
    assert s001["refund_amount"] == Decimal("6.20")
    assert s001["net_sales"] == Decimal("164.00")
    assert s001["void_amount"] == Decimal("20.00")
    assert s001["labour_hours"] == Decimal("10.00")  # 4h server + 6h chef
    assert s001["labour_cost"] == Decimal("147.00")  # 4 x 12.00 + 6 x 16.50 (role default)
    assert s001["labour_cost_pct"] == Decimal("89.63")  # 147 / 164 x 100, half up
    assert s001["sales_per_labour_hour"] == Decimal("16.40")  # 164 / 10


def test_ratios_are_null_when_the_denominator_is_zero(facts: tuple[dict[str, dict[str, Any]], Any]) -> None:
    daily, _ = facts
    s002 = daily["S002"]  # shifts but no sales: the POS export for this site is missing
    assert s002["order_count"] == 0
    assert s002["net_sales"] == Decimal("0.00")
    assert s002["labour_cost"] == Decimal("48.00")
    assert s002["labour_cost_pct"] is None
    assert s002["sales_per_labour_hour"] == Decimal("0.00")


def test_labour_by_role(facts: tuple[Any, dict[tuple[str, str], dict[str, Any]]]) -> None:
    _, by_role = facts
    assert sorted(by_role) == [("S001", "CHEF"), ("S001", "SERVER"), ("S002", "SERVER")]
    chef = by_role[("S001", "CHEF")]
    assert (chef["shift_count"], chef["employee_count"]) == (1, 1)
    assert chef["labour_hours"] == Decimal("6.00")
    assert chef["labour_cost"] == Decimal("99.00")
    assert chef["avg_hourly_rate"] == Decimal("16.50")


def test_dim_date_uses_iso_weekdays(spark: SparkSession) -> None:
    rows = {
        r["calendar_date"]: r for r in build_dim_date(spark, date(2026, 11, 1), date(2026, 11, 8)).collect()
    }
    assert len(rows) == 8
    sunday, monday, saturday = rows[date(2026, 11, 1)], rows[DAY], rows[date(2026, 11, 7)]
    assert (monday["date_key"], monday["day_of_week"], monday["day_name"]) == (20261102, 1, "Monday")
    assert (monday["iso_week"], monday["is_weekend"]) == (45, False)
    assert (sunday["day_of_week"], sunday["iso_week"], sunday["is_weekend"]) == (7, 44, True)
    assert (saturday["day_of_week"], saturday["is_weekend"]) == (6, True)
    assert (monday["quarter"], monday["month_name"]) == (4, "November")
