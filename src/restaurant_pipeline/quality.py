"""Data quality checks that run on every business date before anything is written.

A failed ERROR check raises ``DataQualityError`` and the date is not published: silver
and gold keep their previous state. WARNING checks are recorded in the run report and
never stop a run.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class Severity(StrEnum):
    ERROR = "error"
    WARNING = "warning"


@dataclass(frozen=True)
class CheckResult:
    name: str
    severity: Severity
    passed: bool
    observed: str
    expected: str

    def as_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["severity"] = self.severity.value
        return data


class DataQualityError(RuntimeError):
    """One or more ERROR checks failed for a business date."""

    def __init__(self, business_date: date, failures: Sequence[CheckResult]) -> None:
        self.business_date = business_date
        self.failures = list(failures)
        summary = "; ".join(f"{f.name}: observed {f.observed}, expected {f.expected}" for f in failures)
        super().__init__(f"data quality failed for {business_date.isoformat()}: {summary}")


# --------------------------------------------------------------------- pure checks
def reject_rate(entity: str, accepted: int, rejected: int, max_rate: float) -> CheckResult:
    total = accepted + rejected
    rate = rejected / total if total else 0.0
    return CheckResult(
        name=f"reject_rate.{entity}",
        severity=Severity.ERROR,
        passed=rate <= max_rate,
        observed=f"{rejected}/{total} = {rate:.2%}",
        expected=f"<= {max_rate:.2%}",
    )


def equal_totals(name: str, left: Decimal | int, right: Decimal | int) -> CheckResult:
    return CheckResult(
        name=name,
        severity=Severity.ERROR,
        passed=left == right,
        observed=str(left),
        expected=str(right),
    )


def site_coverage(
    known_sites: Iterable[str], sites_with_sales: Iterable[str], sites_with_shifts: Iterable[str]
) -> list[CheckResult]:
    """Warn when a site has sales but no shifts (or the other way round) on a trading day.

    That pattern usually means one export never arrived, so labour ratios for the site are
    not meaningful until it does.
    """
    sales, shifts, known = set(sites_with_sales), set(sites_with_shifts), set(known_sites)
    no_shifts = sorted((sales - shifts) & known)
    no_sales = sorted((shifts - sales) & known)
    return [
        CheckResult(
            name="coverage.sales_without_shifts",
            severity=Severity.WARNING,
            passed=not no_shifts,
            observed=", ".join(no_shifts) or "none",
            expected="every site with sales also has shifts",
        ),
        CheckResult(
            name="coverage.shifts_without_sales",
            severity=Severity.WARNING,
            passed=not no_sales,
            observed=", ".join(no_sales) or "none",
            expected="every site with shifts also has sales",
        ),
    ]


def raise_on_errors(business_date: date, results: Iterable[CheckResult]) -> None:
    failures = [r for r in results if r.severity is Severity.ERROR and not r.passed]
    if failures:
        raise DataQualityError(business_date, failures)


# ---------------------------------------------------------------- DataFrame checks
def unique_key(name: str, frame: DataFrame, keys: Sequence[str]) -> CheckResult:
    duplicates = frame.groupBy(*keys).count().filter(F.col("count") > 1).count()
    return CheckResult(
        name=f"unique_key.{name}",
        severity=Severity.ERROR,
        passed=duplicates == 0,
        observed=f"{duplicates} duplicated keys on ({', '.join(keys)})",
        expected="0",
    )


def not_null(name: str, frame: DataFrame, columns: Sequence[str]) -> CheckResult:
    condition = F.lit(False)
    for column in columns:
        condition = condition | F.col(column).isNull()
    nulls = frame.filter(condition).count()
    return CheckResult(
        name=f"not_null.{name}",
        severity=Severity.ERROR,
        passed=nulls == 0,
        observed=f"{nulls} rows with NULL in ({', '.join(columns)})",
        expected="0",
    )


def no_orphans(name: str, child: DataFrame, parent: DataFrame, keys: Sequence[str]) -> CheckResult:
    orphans = child.join(parent.select(*keys).distinct(), list(keys), "left_anti").count()
    return CheckResult(
        name=f"referential.{name}",
        severity=Severity.ERROR,
        passed=orphans == 0,
        observed=f"{orphans} rows without a parent on ({', '.join(keys)})",
        expected="0",
    )
