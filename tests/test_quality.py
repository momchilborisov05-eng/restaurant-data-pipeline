from __future__ import annotations

from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from restaurant_pipeline import quality
from restaurant_pipeline.quality import CheckResult, DataQualityError, Severity
from sample_data import DAY


# --------------------------------------------------------------------- pure checks
def test_reject_rate_threshold_is_inclusive() -> None:
    assert quality.reject_rate("order", accepted=90, rejected=10, max_rate=0.10).passed
    failed = quality.reject_rate("order", accepted=89, rejected=11, max_rate=0.10)
    assert not failed.passed
    assert failed.observed == "11/100 = 11.00%"
    assert quality.reject_rate("order", accepted=0, rejected=0, max_rate=0.0).passed


def test_equal_totals_compares_exact_decimals() -> None:
    assert quality.equal_totals("net", Decimal("10.50"), Decimal("10.5")).passed
    assert not quality.equal_totals("net", Decimal("10.50"), Decimal("10.51")).passed


def test_site_coverage_only_warns() -> None:
    sales_no_shifts, shifts_no_sales = quality.site_coverage(
        known_sites=["S001", "S002", "S003"],
        sites_with_sales=["S001", "S002"],
        sites_with_shifts=["S001", "S003"],
    )
    assert (sales_no_shifts.passed, sales_no_shifts.observed) == (False, "S002")
    assert (shifts_no_sales.passed, shifts_no_sales.observed) == (False, "S003")
    assert {sales_no_shifts.severity, shifts_no_sales.severity} == {Severity.WARNING}
    quality.raise_on_errors(DAY, [sales_no_shifts, shifts_no_sales])  # warnings never stop a run


def test_raise_on_errors_lists_every_failed_error() -> None:
    checks = [
        CheckResult("a", Severity.ERROR, True, "0", "0"),
        CheckResult("b", Severity.ERROR, False, "2", "0"),
        CheckResult("c", Severity.ERROR, False, "3", "0"),
    ]
    with pytest.raises(DataQualityError) as raised:
        quality.raise_on_errors(DAY, checks)
    assert [f.name for f in raised.value.failures] == ["b", "c"]
    assert raised.value.business_date == DAY
    assert "2026-11-02" in str(raised.value)


# ---------------------------------------------------------------- DataFrame checks
def test_dataframe_checks(spark: SparkSession) -> None:
    orders = spark.createDataFrame(
        [("O1", "S001"), ("O2", None), ("O2", "S001")], "order_id string, site_id string"
    )
    lines = spark.createDataFrame([("O1", 1), ("O9", 1)], "order_id string, line_no int")

    duplicated = quality.unique_key("orders", orders, ["order_id"])
    assert (duplicated.name, duplicated.passed) == ("unique_key.orders", False)
    assert duplicated.observed.startswith("1 duplicated")
    assert quality.unique_key("lines", lines, ["order_id", "line_no"]).passed

    nulls = quality.not_null("orders", orders, ["order_id", "site_id"])
    assert (nulls.passed, nulls.observed) == (False, "1 rows with NULL in (order_id, site_id)")

    orphans = quality.no_orphans("lines.orders", lines, orders, ["order_id"])
    assert (orphans.name, orphans.passed) == ("referential.lines.orders", False)
    assert orphans.observed.startswith("1 rows without a parent")
