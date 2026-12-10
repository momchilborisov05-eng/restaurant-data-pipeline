from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

from restaurant_pipeline import reconcile

D1 = date(2026, 11, 2)


def test_values_from_spark_json_and_sql_server_compare_equal() -> None:
    assert reconcile.normalise(Decimal("1.50")) == reconcile.normalise("1.5")
    assert reconcile.normalise(3) == reconcile.normalise(Decimal("3.00"))
    assert reconcile.normalise(True) == 1
    assert reconcile.normalise(None) is None


def test_compare_rows_reports_each_differing_value() -> None:
    left = {(D1, "S001"): {"net_sales": Decimal("10.00"), "covers": 4}}
    right = {(D1, "S001"): {"net_sales": "10.01", "covers": 4}}
    result = reconcile.compare_rows("check", left, right, ["net_sales", "covers"])
    assert not result.passed
    assert result.compared == 1
    assert result.mismatches == ["2026-11-02/S001 net_sales: 10.00 != 10.01"]


def test_missing_rows_are_mismatches_unless_treated_as_zero() -> None:
    left = {(D1, "S001"): {"covers": 0}, (D1, "S002"): {"covers": 3}}
    right = {(D1, "S002"): {"covers": 3}}
    strict = reconcile.compare_rows("strict", left, right, ["covers"])
    assert strict.mismatches == ["2026-11-02/S001: row only on the left side"]
    lenient = reconcile.compare_rows("lenient", left, right, ["covers"], missing_as_zero=True)
    assert lenient.passed


def test_null_ratios_match_only_null_ratios() -> None:
    left = {("k",): {"labour_cost_pct": None}}
    assert reconcile.compare_rows(
        "same", left, {("k",): {"labour_cost_pct": None}}, ["labour_cost_pct"]
    ).passed
    other = {("k",): {"labour_cost_pct": Decimal("0")}}
    assert not reconcile.compare_rows("differs", left, other, ["labour_cost_pct"]).passed


def test_totals_sum_every_row_and_skip_nulls() -> None:
    rows: dict[int, dict[str, Any]] = {1: {"a": Decimal("1.10"), "b": None}, 2: {"a": "2.20", "b": 5}}
    assert reconcile.totals(rows, ["a", "b"]) == {"a": Decimal("3.30"), "b": 5}


def test_manifest_rows_are_keyed_like_the_lake_rows() -> None:
    manifest = {
        "expected": {
            "daily_site_totals": {"2026-11-02": {"S001": {"net_sales": "12.00"}}},
            "by_date": {
                "2026-11-02": {
                    "valid": {"order": 5, "order_line": 9, "shift": 3},
                    "rejects": {"order": {"MISSING_KEY": 1}, "order_line": {}, "shift": {}},
                }
            },
        }
    }
    assert reconcile.manifest_daily(manifest) == {(D1, "S001"): {"net_sales": "12.00"}}
    counts = reconcile.manifest_counts(manifest)
    assert counts[(D1, "order", "ACCEPTED")] == {"rows": 5}
    assert counts[(D1, "order", "MISSING_KEY")] == {"rows": 1}
    assert len(counts) == 4
