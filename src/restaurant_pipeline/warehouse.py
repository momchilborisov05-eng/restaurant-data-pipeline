"""SQL Server side: create the database, apply migrations and load gold.

Loading a business date is two steps:

1. Spark writes the gold rows of that date to ``stg.*`` tables over JDBC (the staging
   tables are truncated first, so a retry starts clean);
2. ``dw.usp_merge_daily_facts`` merges staging into the ``dw`` star schema in one
   transaction: new rows are inserted, changed rows updated, and rows of that date that
   are no longer in gold are deleted. Re-loading the same date changes nothing.

Dimensions are merged the same way by ``dw.usp_merge_dimensions``. The staging tables
are shared, so only one load should run against a database at a time.
"""

from __future__ import annotations

import re
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import Any

import pymssql
from pyspark.sql import DataFrame, SparkSession

from restaurant_pipeline.config import LakePaths, SqlServerSettings
from restaurant_pipeline.lake import read_partition, read_table
from restaurant_pipeline.migrations import Migration, apply, default_migrations_dir, discover
from restaurant_pipeline.spark import MSSQL_JDBC_DRIVER

DATABASE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")

# Columns sent to staging, in the order of the stg tables (natural keys, no surrogate keys).
STAGE_COLUMNS = {
    "dim_date": (
        "date_key",
        "calendar_date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day_of_month",
        "day_of_week",
        "day_name",
        "iso_week",
        "is_weekend",
    ),
    "dim_site": ("site_id", "site_name", "city", "region", "seats", "opened_on"),
    "dim_role": ("role_code", "role_name", "department", "default_hourly_rate"),
    "fact_daily_site_kpis": (
        "business_date",
        "site_id",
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
        "labour_cost_pct",
        "sales_per_labour_hour",
    ),
    "fact_labour_by_role": (
        "business_date",
        "site_id",
        "role_code",
        "shift_count",
        "employee_count",
        "labour_hours",
        "labour_cost",
        "avg_hourly_rate",
    ),
}

DAILY_VIEW_COLUMNS = STAGE_COLUMNS["fact_daily_site_kpis"]
ROLE_COLUMNS = STAGE_COLUMNS["fact_labour_by_role"]


# ------------------------------------------------------------------------ connection
def connect(settings: SqlServerSettings, *, database: str | None = None, autocommit: bool = False) -> Any:
    return pymssql.connect(
        server=settings.host,
        port=str(settings.port),
        user=settings.user,
        password=settings.password,
        database=database or settings.database,
        autocommit=autocommit,
        login_timeout=10,
        timeout=600,
        # TDS 7.3+ returns DATE columns as dates; older protocol versions send strings.
        tds_version="7.4",
    )


@contextmanager
def connection(
    settings: SqlServerSettings, *, database: str | None = None, autocommit: bool = False
) -> Iterator[Any]:
    conn = connect(settings, database=database, autocommit=autocommit)
    try:
        yield conn
    finally:
        conn.close()


def wait_for_server(settings: SqlServerSettings, timeout_seconds: float) -> None:
    """Poll until SQL Server accepts logins (a fresh container needs a few seconds)."""
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            with connection(settings, database="master", autocommit=True) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT 1")
                cursor.fetchall()
                return
        except pymssql.Error as error:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"SQL Server at {settings.host}:{settings.port} not ready: {error}"
                ) from error
            time.sleep(3)


def ensure_database(settings: SqlServerSettings) -> bool:
    """Create the target database if it does not exist. Returns True if it was created."""
    if not DATABASE_NAME.match(settings.database):
        raise ValueError(f"unsupported database name {settings.database!r}")
    with connection(settings, database="master", autocommit=True) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT DB_ID(%s)", (settings.database,))
        row = cursor.fetchone()
        if row is not None and row[0] is not None:
            return False
        # The name was validated above; CREATE DATABASE does not accept a parameter.
        cursor.execute(f"CREATE DATABASE [{settings.database}]")
        return True


def drop_database(settings: SqlServerSettings) -> None:
    if not DATABASE_NAME.match(settings.database):
        raise ValueError(f"unsupported database name {settings.database!r}")
    with connection(settings, database="master", autocommit=True) as conn:
        cursor = conn.cursor()
        cursor.execute(
            f"IF DB_ID(N'{settings.database}') IS NOT NULL BEGIN "
            f"ALTER DATABASE [{settings.database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
            f"DROP DATABASE [{settings.database}]; END"
        )


def migrate(settings: SqlServerSettings, directory: Path | None = None) -> list[Migration]:
    """Create the database if needed and apply pending migrations. Returns what was applied."""
    ensure_database(settings)
    migrations = discover(directory or default_migrations_dir())
    with connection(settings) as conn:
        return apply(conn, migrations)


# ---------------------------------------------------------------------------- loading
def _merge_stats(rows: Sequence[Sequence[Any]]) -> list[dict[str, Any]]:
    """Result set of the merge procedures: table_name, inserted, updated, deleted, staged_rows."""
    return [
        {
            "table": str(row[0]),
            "inserted": int(row[1]),
            "updated": int(row[2]),
            "deleted": int(row[3]),
            "staged": int(row[4]),
        }
        for row in rows
    ]


class SqlServerLoader:
    """Stages gold tables with Spark JDBC and merges them with the dw stored procedures."""

    def __init__(self, spark: SparkSession, settings: SqlServerSettings) -> None:
        self.spark = spark
        self.settings = settings

    def stage(self, frame: DataFrame, table: str) -> None:
        """Replace the contents of ``stg.<table>`` with ``frame``."""
        (
            frame.select(*STAGE_COLUMNS[table])
            .write.format("jdbc")
            .option("url", self.settings.jdbc_url)
            .option("driver", MSSQL_JDBC_DRIVER)
            .option("user", self.settings.user)
            .option("password", self.settings.password)
            .option("dbtable", f"stg.{table}")
            # Keep the stg table definition: TRUNCATE it instead of dropping it.
            .option("truncate", "true")
            .option("batchsize", 5000)
            .mode("overwrite")
            .save()
        )

    def clear_stage(self, table: str) -> None:
        if table not in STAGE_COLUMNS:
            raise ValueError(f"unknown staging table {table!r}")
        with connection(self.settings, autocommit=True) as conn:
            conn.cursor().execute(f"TRUNCATE TABLE stg.{table}")

    def execute(self, statement: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
        """Run a merge procedure and return its per-table insert/update/delete counts."""
        with connection(self.settings, autocommit=True) as conn:
            cursor = conn.cursor()
            if params is None:
                cursor.execute(statement)
            else:
                cursor.execute(statement, params)
            return _merge_stats(cursor.fetchall())

    def load_dimensions(self, lake: LakePaths) -> list[dict[str, Any]]:
        for table in ("dim_date", "dim_site", "dim_role"):
            self.stage(read_table(self.spark, lake.gold(table)), table)
        return self.execute("EXEC dw.usp_merge_dimensions")

    def load_business_date(self, lake: LakePaths, business_date: date) -> list[dict[str, Any]]:
        for table in ("fact_daily_site_kpis", "fact_labour_by_role"):
            path = lake.gold(table)
            if path.exists():
                self.stage(read_partition(self.spark, path, "business_date", business_date), table)
            else:
                self.clear_stage(table)
        return self.execute("EXEC dw.usp_merge_daily_facts @business_date = %s", (business_date,))


# --------------------------------------------------------------------------- reading
def _rows(settings: SqlServerSettings, query: str) -> list[tuple[Any, ...]]:
    with connection(settings, autocommit=True) as conn:
        cursor = conn.cursor()
        cursor.execute(query)
        return [tuple(row) for row in cursor.fetchall()]


def _as_date(value: Any) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


def daily_kpis(settings: SqlServerSettings) -> dict[tuple[date, str], dict[str, Any]]:
    """Every row of the reporting view, keyed by business date and site."""
    measures = DAILY_VIEW_COLUMNS[2:]
    query = f"SELECT business_date, site_id, {', '.join(measures)} FROM dw.vw_site_daily_kpis"
    return {
        (_as_date(row[0]), row[1]): dict(zip(measures, row[2:], strict=True))
        for row in _rows(settings, query)
    }


def labour_by_role(settings: SqlServerSettings) -> dict[tuple[date, str, str], dict[str, Any]]:
    measures = ROLE_COLUMNS[3:]
    query = (
        "SELECT d.calendar_date, s.site_id, r.role_code, "
        + ", ".join(f"f.{m}" for m in measures)
        + " FROM dw.fact_labour_by_role AS f"
        " JOIN dw.dim_date AS d ON d.date_key = f.date_key"
        " JOIN dw.dim_site AS s ON s.site_key = f.site_key"
        " JOIN dw.dim_role AS r ON r.role_key = f.role_key"
    )
    return {
        (_as_date(row[0]), row[1], row[2]): dict(zip(measures, row[3:], strict=True))
        for row in _rows(settings, query)
    }


def table_counts(settings: SqlServerSettings) -> dict[str, int]:
    tables = (
        "dw.dim_date",
        "dw.dim_site",
        "dw.dim_role",
        "dw.fact_daily_site_kpis",
        "dw.fact_labour_by_role",
        "dw.load_log",
    )
    query = " UNION ALL ".join(f"SELECT '{t}', COUNT_BIG(*) FROM {t}" for t in tables)
    return {str(row[0]): int(row[1]) for row in _rows(settings, query)}
