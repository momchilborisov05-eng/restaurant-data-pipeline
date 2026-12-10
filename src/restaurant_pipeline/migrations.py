"""A small migration runner for the versioned T-SQL scripts in ``sql/migrations``.

Files are named ``V<nnn>__<name>.sql`` and applied in version order. Each file is split
into batches on ``GO`` lines (as sqlcmd and SSMS do) and applied in one transaction,
together with its row in ``dbo.schema_migrations``. A migration that was already applied
is skipped; if its file has changed since (different checksum) the runner stops,
because the database no longer matches the scripts. Changes go in a new migration.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

MIGRATION_FILE = re.compile(r"^V(\d{3})__([a-z0-9_]+)\.sql$")
BATCH_SEPARATOR = re.compile(r"^[ \t]*GO[ \t]*$", re.IGNORECASE | re.MULTILINE)

HISTORY_TABLE_DDL = """
IF OBJECT_ID(N'dbo.schema_migrations', N'U') IS NULL
CREATE TABLE dbo.schema_migrations (
    version     INT           NOT NULL CONSTRAINT pk_schema_migrations PRIMARY KEY,
    name        NVARCHAR(200) NOT NULL,
    checksum    CHAR(64)      NOT NULL,
    applied_at  DATETIME2(0)  NOT NULL CONSTRAINT df_schema_migrations_applied_at DEFAULT SYSUTCDATETIME()
);
"""


class MigrationError(RuntimeError):
    """The migration files or the migration history are not in a state the runner accepts."""


class Cursor(Protocol):
    def execute(self, operation: str, params: Any = ...) -> Any: ...

    def fetchall(self) -> list[Any]: ...

    def close(self) -> Any: ...


class Connection(Protocol):
    def cursor(self) -> Cursor: ...

    def commit(self) -> Any: ...

    def rollback(self) -> Any: ...


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str
    checksum: str

    @property
    def label(self) -> str:
        return f"V{self.version:03d}__{self.name}"

    @property
    def batches(self) -> list[str]:
        return split_batches(self.sql)


def default_migrations_dir() -> Path:
    """``restaurant_pipeline/sql/migrations`` in a wheel, ``<repo>/sql/migrations`` in a checkout."""
    packaged = Path(__file__).resolve().parent / "sql" / "migrations"
    if packaged.is_dir():
        return packaged
    return Path(__file__).resolve().parents[2] / "sql" / "migrations"


def split_batches(sql: str) -> list[str]:
    """Split a script on lines that contain only ``GO``; drop empty batches."""
    return [batch.strip() for batch in BATCH_SEPARATOR.split(sql) if batch.strip()]


def checksum(content: bytes) -> str:
    """SHA-256 of the file with line endings normalised, so a Windows checkout matches Linux."""
    return hashlib.sha256(content.replace(b"\r\n", b"\n")).hexdigest()


def discover(directory: Path) -> list[Migration]:
    if not directory.is_dir():
        raise MigrationError(f"migration folder {directory} does not exist")
    migrations: list[Migration] = []
    for path in sorted(directory.glob("*.sql")):
        match = MIGRATION_FILE.match(path.name)
        if not match:
            raise MigrationError(f"{path.name} does not follow the V<nnn>__<name>.sql naming rule")
        content = path.read_bytes()
        migrations.append(
            Migration(
                version=int(match.group(1)),
                name=match.group(2),
                sql=content.replace(b"\r\n", b"\n").decode("utf-8"),
                checksum=checksum(content),
            )
        )
    migrations.sort(key=lambda m: m.version)
    versions = [m.version for m in migrations]
    if versions != list(range(1, len(versions) + 1)):
        raise MigrationError(f"migration versions must run 1..n without gaps or duplicates, found {versions}")
    return migrations


def pending(migrations: Sequence[Migration], applied: dict[int, str]) -> list[Migration]:
    """Migrations still to apply. Fails if an applied migration is missing or was edited."""
    known = {m.version: m for m in migrations}
    for version, applied_checksum in sorted(applied.items()):
        migration = known.get(version)
        if migration is None:
            raise MigrationError(f"V{version:03d} is recorded as applied but its file is missing")
        if migration.checksum != applied_checksum.strip():
            raise MigrationError(
                f"{migration.label} was changed after it was applied (checksum mismatch); "
                "put the change in a new migration instead"
            )
    return [m for m in migrations if m.version not in applied]


def applied_versions(connection: Connection) -> dict[int, str]:
    cursor = connection.cursor()
    try:
        cursor.execute(HISTORY_TABLE_DDL)
        cursor.execute("SELECT version, checksum FROM dbo.schema_migrations")
        rows = cursor.fetchall()
    finally:
        cursor.close()
    connection.commit()
    return {int(row[0]): str(row[1]) for row in rows}


def apply(connection: Connection, migrations: Sequence[Migration]) -> list[Migration]:
    """Apply pending migrations, each in its own transaction. Returns what was applied.

    The connection must not be in autocommit mode, or a failed migration would leave
    half of its batches behind.
    """
    to_apply = pending(migrations, applied_versions(connection))
    for migration in to_apply:
        cursor = connection.cursor()
        try:
            for batch in migration.batches:
                cursor.execute(batch)
            cursor.execute(
                "INSERT INTO dbo.schema_migrations (version, name, checksum) VALUES (%s, %s, %s)",
                (migration.version, migration.name, migration.checksum),
            )
            connection.commit()
        except Exception as error:
            connection.rollback()
            raise MigrationError(f"{migration.label} failed: {error}") from error
        finally:
            cursor.close()
    return to_apply
