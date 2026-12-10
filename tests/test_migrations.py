from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest

from restaurant_pipeline import migrations
from restaurant_pipeline.migrations import Migration, MigrationError


def write(directory: Path, name: str, content: str) -> None:
    (directory / name).write_text(content, encoding="utf-8")


# ----------------------------------------------------------------------- batches
def test_split_batches_splits_only_on_lines_that_are_just_go() -> None:
    sql = "CREATE TABLE a (x INT);\nGO\n  go  \nSELECT 'GO' AS word;\nGOTO_label:\nGO\n"
    assert migrations.split_batches(sql) == ["CREATE TABLE a (x INT);", "SELECT 'GO' AS word;\nGOTO_label:"]


def test_checksum_ignores_windows_line_endings() -> None:
    assert migrations.checksum(b"SELECT 1;\r\nGO\r\n") == migrations.checksum(b"SELECT 1;\nGO\n")
    assert migrations.checksum(b"SELECT 1;") != migrations.checksum(b"SELECT 2;")


# --------------------------------------------------------------------- discovery
def test_discover_returns_migrations_in_version_order(tmp_path: Path) -> None:
    write(tmp_path, "V002__second.sql", "SELECT 2;")
    write(tmp_path, "V001__first.sql", "SELECT 1;")
    found = migrations.discover(tmp_path)
    assert [m.label for m in found] == ["V001__first", "V002__second"]


def test_discover_rejects_a_gap_in_versions(tmp_path: Path) -> None:
    write(tmp_path, "V001__first.sql", "SELECT 1;")
    write(tmp_path, "V003__third.sql", "SELECT 3;")
    with pytest.raises(MigrationError, match="without gaps"):
        migrations.discover(tmp_path)


def test_discover_rejects_a_badly_named_file(tmp_path: Path) -> None:
    write(tmp_path, "001_init.sql", "SELECT 1;")
    with pytest.raises(MigrationError, match="naming rule"):
        migrations.discover(tmp_path)


def strip_leading_comments(batch: str) -> str:
    lines = batch.splitlines()
    while lines and (not lines[0].strip() or lines[0].lstrip().startswith("--")):
        lines.pop(0)
    return "\n".join(lines)


def test_repository_migrations_are_well_formed() -> None:
    found = migrations.discover(migrations.default_migrations_dir())
    assert [m.label for m in found] == [
        "V001__create_schemas",
        "V002__create_dimensions",
        "V003__create_facts",
        "V004__create_staging",
        "V005__create_merge_procedures",
        "V006__create_reporting_views",
    ]
    for migration in found:
        # pymssql treats % as a parameter marker when parameters are passed.
        assert "%" not in migration.sql, migration.label
        for batch in migration.batches:
            body = strip_leading_comments(batch)
            # T-SQL requires CREATE PROCEDURE and CREATE VIEW to start their batch.
            if re.search(r"CREATE OR ALTER (PROCEDURE|VIEW)", body):
                assert re.match(r"CREATE OR ALTER (PROCEDURE|VIEW)", body), migration.label
                assert len(re.findall(r"CREATE OR ALTER (PROCEDURE|VIEW)", body)) == 1


# ------------------------------------------------------------------- applying
class FakeCursor:
    def __init__(self, connection: FakeConnection) -> None:
        self.connection = connection
        self.result: list[Any] = []

    def execute(self, operation: str, params: Any = None) -> None:
        if self.connection.fail_on and self.connection.fail_on in operation:
            raise RuntimeError("syntax error")
        self.connection.statements.append((operation.strip(), params))
        if operation.startswith("SELECT version, checksum"):
            self.result = [(v, c) for v, c in self.connection.history.items()]
        elif operation.startswith("INSERT INTO dbo.schema_migrations"):
            version, _name, digest = params
            self.connection.pending_history[version] = digest

    def fetchall(self) -> list[Any]:
        return self.result

    def close(self) -> None:
        pass


class FakeConnection:
    def __init__(self, history: dict[int, str] | None = None, fail_on: str | None = None) -> None:
        self.history = dict(history or {})
        self.pending_history: dict[int, str] = {}
        self.statements: list[tuple[str, Any]] = []
        self.commits = 0
        self.rollbacks = 0
        self.fail_on = fail_on

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1
        self.history.update(self.pending_history)
        self.pending_history.clear()

    def rollback(self) -> None:
        self.rollbacks += 1
        self.pending_history.clear()


def migration(version: int, sql: str) -> Migration:
    return Migration(version, f"step_{version}", sql, migrations.checksum(sql.encode()))


def test_apply_runs_each_pending_migration_once() -> None:
    steps = [migration(1, "SELECT 1;\nGO\nSELECT 11;"), migration(2, "SELECT 2;")]
    connection = FakeConnection()

    applied = migrations.apply(connection, steps)
    assert [m.version for m in applied] == [1, 2]
    executed = [sql for sql, _ in connection.statements]
    assert "SELECT 1;" in executed
    assert "SELECT 11;" in executed
    assert set(connection.history) == {1, 2}

    again = migrations.apply(connection, steps)
    assert again == []


def test_apply_refuses_an_edited_migration() -> None:
    connection = FakeConnection(history={1: migrations.checksum(b"SELECT 1;")})
    with pytest.raises(MigrationError, match="checksum mismatch"):
        migrations.apply(connection, [migration(1, "SELECT 100;")])


def test_apply_refuses_when_an_applied_file_is_missing() -> None:
    connection = FakeConnection(history={1: migrations.checksum(b"SELECT 1;"), 2: "y" * 64})
    with pytest.raises(MigrationError, match="file is missing"):
        migrations.apply(connection, [migration(1, "SELECT 1;")])


def test_a_failing_migration_is_rolled_back_and_not_recorded() -> None:
    steps = [migration(1, "SELECT 1;"), migration(2, "SELECT 2;\nGO\nBROKEN;")]
    connection = FakeConnection(fail_on="BROKEN")
    with pytest.raises(MigrationError, match="V002__step_2 failed"):
        migrations.apply(connection, steps)
    assert set(connection.history) == {1}
    assert connection.rollbacks == 1
