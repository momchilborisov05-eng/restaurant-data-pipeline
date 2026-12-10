"""Pipeline settings: business rules, lake layout and SQL Server connection."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

# A trading day runs from 05:00 to 04:59 the next morning, so a sale rung up at
# 01:30 belongs to the previous business date. This is how restaurants close their day.
BUSINESS_DAY_CUTOFF_HOUR = 5

# Timestamps in the POS and time-and-attendance exports are ISO local time.
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"

# A shift longer than this is treated as a missed clock-out, not real work.
MAX_SHIFT_HOURS = 16

# Hard data-quality limit: if more than this share of a feed's records for one
# business date is rejected, the run stops instead of publishing partial numbers.
DEFAULT_MAX_REJECT_RATE = 0.10

# Calendar covered by dim_date.
CALENDAR_START = date(2025, 1, 1)
CALENDAR_END = date(2027, 12, 31)


@dataclass(frozen=True)
class LakePaths:
    """Folder layout of the local lakehouse (one folder per table)."""

    root: Path

    def bronze(self, table: str) -> Path:
        return self.root / "bronze" / table

    def silver(self, table: str) -> Path:
        return self.root / "silver" / table

    def gold(self, table: str) -> Path:
        return self.root / "gold" / table

    @property
    def runs(self) -> Path:
        # Leading underscore: Spark ignores this folder when it lists table files.
        return self.root / "_runs"


@dataclass(frozen=True)
class LandingPaths:
    """Where source systems drop files, partitioned by the day each file arrived."""

    root: Path

    def feed(self, feed: str) -> Path:
        return self.root / feed

    def arrival(self, feed: str, arrival_date: date) -> Path:
        return self.root / feed / f"arrival_date={arrival_date.isoformat()}"

    @property
    def reference(self) -> Path:
        return self.root / "reference"

    @property
    def manifest(self) -> Path:
        return self.root / "_generator_manifest.json"


@dataclass(frozen=True)
class SqlServerSettings:
    """Connection settings for the SQL Server warehouse, read from MSSQL_* variables."""

    host: str
    port: int
    user: str
    password: str = field(repr=False)
    database: str

    @classmethod
    def from_env(cls, database: str | None = None) -> SqlServerSettings:
        password = os.environ.get("MSSQL_PASSWORD")
        if not password:
            raise RuntimeError("MSSQL_PASSWORD is not set; SQL Server settings come from MSSQL_* variables")
        return cls(
            host=os.environ.get("MSSQL_HOST", "localhost"),
            port=int(os.environ.get("MSSQL_PORT", "1433")),
            user=os.environ.get("MSSQL_USER", "sa"),
            password=password,
            database=database or os.environ.get("MSSQL_DATABASE", "restaurant_dw"),
        )

    def with_database(self, database: str) -> SqlServerSettings:
        return SqlServerSettings(self.host, self.port, self.user, self.password, database)

    @property
    def jdbc_url(self) -> str:
        # trustServerCertificate is needed for the self-signed certificate of a
        # local or CI SQL Server container. Point it at a real CA for anything else.
        return (
            f"jdbc:sqlserver://{self.host}:{self.port};databaseName={self.database};"
            "encrypt=true;trustServerCertificate=true"
        )
