"""Shared fixtures.

Spark tests need a Java runtime. Locally they are skipped when there is none; in CI
(``CI`` is set by GitHub Actions) a missing Java fails the run instead, so a broken
CI image can never turn the Spark tests into silent skips.
"""

from __future__ import annotations

import os
import shutil
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession


def _java_available() -> bool:
    java_home = os.environ.get("JAVA_HOME")
    if java_home and os.path.exists(os.path.join(java_home, "bin")):
        return True
    return shutil.which("java") is not None


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    if not _java_available():
        if os.environ.get("CI"):
            pytest.fail("Java is not installed, but the Spark tests must run in CI")
        pytest.skip("Spark tests need Java 17; they always run in CI")
    from restaurant_pipeline.spark import build_spark

    session = build_spark(
        "restaurant-pipeline-tests",
        master="local[2]",
        shuffle_partitions=2,
        with_jdbc=bool(os.environ.get("MSSQL_PASSWORD")),
    )
    yield session
    session.stop()
