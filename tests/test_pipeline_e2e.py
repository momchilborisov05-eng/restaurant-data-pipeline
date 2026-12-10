"""The whole lake pipeline on generated data: landing files -> bronze -> silver -> gold.

The generator writes a manifest of what the pipeline should produce (accepted rows and
rejects per date and reason, and the expected daily KPIs per site), worked out
independently in plain Python. These tests hold the Spark output to it.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from restaurant_pipeline import reconcile
from restaurant_pipeline.config import LakePaths, LandingPaths
from restaurant_pipeline.generator import GeneratorConfig, generate
from restaurant_pipeline.gold import DAILY_MEASURES, ROLE_MEASURES
from restaurant_pipeline.pipeline import RunOptions, RunReport, replay, run
from restaurant_pipeline.quality import DataQualityError

pytestmark = pytest.mark.fileio

# Four sites give 37 to 46 shift rows per day. With three sites a day can have about 20,
# and three dirty shifts then push that day's shift reject rate past the default 10% limit.
CONFIG = GeneratorConfig(sites=4, days=4, start_date=date(2026, 11, 2), seed=7, late_files=1)
DAILY_COLUMNS = ["date_key", *DAILY_MEASURES, "labour_cost_pct", "sales_per_labour_hour"]
ROLE_COLUMNS = ["date_key", *ROLE_MEASURES, "avg_hourly_rate"]


@pytest.fixture(scope="module")
def landing(tmp_path_factory: pytest.TempPathFactory) -> LandingPaths:
    root = tmp_path_factory.mktemp("landing")
    generate(CONFIG, root)
    return LandingPaths(root)


@pytest.fixture(scope="module")
def manifest(landing: LandingPaths) -> dict[str, Any]:
    return reconcile.load_manifest(landing.manifest)


@pytest.fixture(scope="module")
def full_run(
    spark: SparkSession, landing: LandingPaths, tmp_path_factory: pytest.TempPathFactory
) -> tuple[LakePaths, RunReport]:
    lake = LakePaths(tmp_path_factory.mktemp("lake"))
    report = run(spark, landing, lake, RunOptions(), step_summary=False)
    return lake, report


def assert_passed(comparison: reconcile.Comparison) -> None:
    assert comparison.passed, "\n".join([comparison.name, *comparison.mismatches[:20]])


def test_every_business_date_is_processed(full_run: tuple[LakePaths, RunReport]) -> None:
    lake, report = full_run
    assert [d.business_date for d in report.dates] == CONFIG.business_dates
    assert all(check.passed for d in report.dates for check in d.checks if check.severity == "error")
    assert list(lake.runs.glob("*.json"))


def test_silver_rows_and_rejects_match_the_manifest(
    spark: SparkSession, full_run: tuple[LakePaths, RunReport], manifest: dict[str, Any]
) -> None:
    lake, _ = full_run
    assert_passed(reconcile.silver_vs_manifest(spark, lake, manifest))


def test_gold_kpis_match_the_manifest(
    spark: SparkSession, full_run: tuple[LakePaths, RunReport], manifest: dict[str, Any]
) -> None:
    lake, _ = full_run
    comparison = reconcile.gold_vs_manifest(spark, lake, manifest)
    assert comparison.compared == CONFIG.sites * CONFIG.days
    assert_passed(comparison)


def test_rerunning_gives_the_same_tables(
    spark: SparkSession, landing: LandingPaths, full_run: tuple[LakePaths, RunReport]
) -> None:
    lake, _ = full_run
    daily_before = reconcile.gold_daily(spark, lake)
    roles_before = reconcile.gold_labour_by_role(spark, lake)
    counts_before = reconcile.silver_counts(spark, lake)

    run(spark, landing, lake, RunOptions(), step_summary=False)

    assert_passed(
        reconcile.compare_rows("daily", reconcile.gold_daily(spark, lake), daily_before, DAILY_COLUMNS)
    )
    assert_passed(
        reconcile.compare_rows(
            "by role", reconcile.gold_labour_by_role(spark, lake), roles_before, ROLE_COLUMNS
        )
    )
    assert reconcile.silver_counts(spark, lake) == counts_before


def test_daily_replay_converges_to_the_full_run(
    spark: SparkSession,
    landing: LandingPaths,
    full_run: tuple[LakePaths, RunReport],
    tmp_path: Path,
) -> None:
    full_lake, _ = full_run
    replay_lake = LakePaths(tmp_path / "lake")

    reports = replay(spark, landing, replay_lake)

    # One run per landing folder, including the late and re-sent files.
    assert len(reports) > CONFIG.days
    assert_passed(
        reconcile.compare_rows(
            "daily replay vs full run",
            reconcile.gold_daily(spark, replay_lake),
            reconcile.gold_daily(spark, full_lake),
            DAILY_COLUMNS,
        )
    )
    assert reconcile.silver_counts(spark, replay_lake) == reconcile.silver_counts(spark, full_lake)


def test_a_failed_check_stops_the_run_before_gold_is_written(
    spark: SparkSession, landing: LandingPaths, tmp_path: Path
) -> None:
    lake = LakePaths(tmp_path / "lake")
    with pytest.raises(DataQualityError) as raised:
        run(spark, landing, lake, RunOptions(max_reject_rate=0.0), step_summary=False)
    assert raised.value.business_date == CONFIG.start_date
    assert any(f.name.startswith("reject_rate.") for f in raised.value.failures)
    assert not lake.gold("fact_daily_site_kpis").exists()
    assert not lake.silver("orders").exists()
