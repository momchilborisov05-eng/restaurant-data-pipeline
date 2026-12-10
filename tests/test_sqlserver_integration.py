"""Lake to SQL Server, against a real SQL Server (the CI integration job runs one in Docker).

Each test session works in its own throwaway database, which is dropped at the end.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from datetime import date

import pymssql
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from restaurant_pipeline import reconcile, warehouse
from restaurant_pipeline.config import LakePaths, LandingPaths, SqlServerSettings
from restaurant_pipeline.generator import GeneratorConfig, generate
from restaurant_pipeline.lake import read_partition, read_table
from restaurant_pipeline.pipeline import RunOptions, RunReport, run, sql_changes
from restaurant_pipeline.warehouse import SqlServerLoader

pytestmark = [pytest.mark.integration, pytest.mark.fileio]

CONFIG = GeneratorConfig(sites=3, days=3, start_date=date(2026, 11, 2), seed=11, late_files=1)


@pytest.fixture(scope="module")
def settings() -> Iterator[SqlServerSettings]:
    if not os.environ.get("MSSQL_PASSWORD"):
        if os.environ.get("CI"):
            pytest.fail("MSSQL_PASSWORD is not set, but the integration tests must run in CI")
        pytest.skip("needs a SQL Server; set MSSQL_PASSWORD (and MSSQL_HOST/PORT/USER)")
    test_db = SqlServerSettings.from_env().with_database(f"rdp_it_{uuid.uuid4().hex[:10]}")
    warehouse.wait_for_server(test_db, 120)
    yield test_db
    warehouse.drop_database(test_db)


@pytest.fixture(scope="module")
def migrated(settings: SqlServerSettings) -> list[str]:
    return [m.label for m in warehouse.migrate(settings)]


@pytest.fixture(scope="module")
def loaded(
    spark: SparkSession,
    settings: SqlServerSettings,
    migrated: list[str],
    tmp_path_factory: pytest.TempPathFactory,
) -> tuple[LakePaths, RunReport, RunReport]:
    landing = LandingPaths(tmp_path_factory.mktemp("landing"))
    generate(CONFIG, landing.root)
    lake = LakePaths(tmp_path_factory.mktemp("lake"))
    loader = SqlServerLoader(spark, settings)
    first = run(spark, landing, lake, RunOptions(), loader=loader, step_summary=False)
    second = run(spark, landing, lake, RunOptions(), loader=loader, step_summary=False)
    return lake, first, second


def test_migrations_apply_once(settings: SqlServerSettings, migrated: list[str]) -> None:
    assert len(migrated) == 6
    assert warehouse.migrate(settings) == []


def test_first_load_inserts_and_a_rerun_changes_nothing(
    loaded: tuple[LakePaths, RunReport, RunReport],
) -> None:
    _, first, second = loaded
    assert sql_changes(first)["inserted"] > 0
    assert sql_changes(second) == {"inserted": 0, "updated": 0, "deleted": 0}
    for date_report in second.dates:
        for table in date_report.sql_load:
            assert table["staged"] > 0, table


def test_sql_server_matches_gold(
    spark: SparkSession, settings: SqlServerSettings, loaded: tuple[LakePaths, RunReport, RunReport]
) -> None:
    lake = loaded[0]
    gold_daily = reconcile.gold_daily(spark, lake)
    comparisons = reconcile.sql_vs_gold(
        gold_daily,
        reconcile.gold_labour_by_role(spark, lake),
        warehouse.daily_kpis(settings),
        warehouse.labour_by_role(settings),
    )
    for comparison in comparisons:
        assert comparison.passed, "\n".join([comparison.name, *comparison.mismatches[:20]])
    counts = warehouse.table_counts(settings)
    assert counts["dw.fact_daily_site_kpis"] == len(gold_daily) > 0
    assert counts["dw.dim_site"] == read_table(spark, lake.gold("dim_site")).count()


def test_a_row_missing_from_gold_is_deleted_for_that_date_only(
    spark: SparkSession, settings: SqlServerSettings, loaded: tuple[LakePaths, RunReport, RunReport]
) -> None:
    lake = loaded[0]
    loader = SqlServerLoader(spark, settings)
    day = CONFIG.start_date
    daily = read_partition(spark, lake.gold("fact_daily_site_kpis"), "business_date", day)
    by_role = read_partition(spark, lake.gold("fact_labour_by_role"), "business_date", day)
    site = sorted(r["site_id"] for r in by_role.select("site_id").distinct().collect())[0]
    role_rows = by_role.filter(F.col("site_id") == site).count()
    total = warehouse.table_counts(settings)["dw.fact_daily_site_kpis"]

    loader.stage(daily.filter(F.col("site_id") != site), "fact_daily_site_kpis")
    loader.stage(by_role.filter(F.col("site_id") != site), "fact_labour_by_role")
    removed = {r["table"]: r for r in loader.execute(_merge_call(), (day,))}

    assert removed["dw.fact_daily_site_kpis"]["deleted"] == 1
    assert removed["dw.fact_labour_by_role"]["deleted"] == role_rows
    assert removed["dw.fact_daily_site_kpis"]["inserted"] == 0
    # Only that one row of that one date is gone; other dates keep all their rows.
    assert warehouse.table_counts(settings)["dw.fact_daily_site_kpis"] == total - 1

    restored = {r["table"]: r for r in loader.load_business_date(lake, day)}
    assert restored["dw.fact_daily_site_kpis"]["inserted"] == 1
    assert restored["dw.fact_labour_by_role"]["inserted"] == role_rows
    assert warehouse.table_counts(settings)["dw.fact_daily_site_kpis"] == total


def test_the_merge_refuses_staging_rows_of_another_date(
    spark: SparkSession, settings: SqlServerSettings, loaded: tuple[LakePaths, RunReport, RunReport]
) -> None:
    lake = loaded[0]
    loader = SqlServerLoader(spark, settings)
    day, other_day = CONFIG.business_dates[0], CONFIG.business_dates[1]
    loader.stage(
        read_partition(spark, lake.gold("fact_daily_site_kpis"), "business_date", day), "fact_daily_site_kpis"
    )
    loader.clear_stage("fact_labour_by_role")
    before = warehouse.table_counts(settings)
    with pytest.raises(pymssql.Error, match="staging holds rows for a date other than"):
        loader.execute(_merge_call(), (other_day,))
    assert warehouse.table_counts(settings) == before


def test_the_merge_refuses_a_date_outside_the_calendar(
    spark: SparkSession, settings: SqlServerSettings, loaded: tuple[LakePaths, RunReport, RunReport]
) -> None:
    loader = SqlServerLoader(spark, settings)
    with pytest.raises(pymssql.Error, match=r"is not in dw\.dim_date"):
        loader.execute(_merge_call(), (date(2030, 1, 1),))


def test_weekly_view_adds_up_the_daily_rows(
    settings: SqlServerSettings, loaded: tuple[LakePaths, RunReport, RunReport]
) -> None:
    daily = warehouse.daily_kpis(settings)
    with warehouse.connection(settings, autocommit=True) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT SUM(net_sales), SUM(trading_days) FROM dw.vw_site_weekly_kpis")
        net_sales, trading_days = cursor.fetchone()
    assert net_sales == sum(row["net_sales"] for row in daily.values())
    assert trading_days == len(daily)


def _merge_call() -> str:
    return "EXEC dw.usp_merge_daily_facts @business_date = %s"
