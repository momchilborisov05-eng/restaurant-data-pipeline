from __future__ import annotations

import argparse
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from restaurant_pipeline import cli


def parse(*argv: str) -> argparse.Namespace:
    return cli.build_parser().parse_args(list(argv))


def test_business_dates_can_be_repeated_and_combined_with_a_range() -> None:
    args = parse(
        "run",
        "--business-date",
        "2026-11-10",
        "--start-date",
        "2026-11-02",
        "--end-date",
        "2026-11-04",
        "--business-date",
        "2026-11-03",
    )
    assert cli._business_dates(args) == [
        date(2026, 11, 2),
        date(2026, 11, 3),
        date(2026, 11, 4),
        date(2026, 11, 10),
    ]


def test_no_business_date_means_every_ingested_date() -> None:
    assert cli._business_dates(parse("run")) == []


def test_a_range_needs_both_ends() -> None:
    with pytest.raises(SystemExit):
        cli._business_dates(parse("run", "--start-date", "2026-11-02"))


def test_a_range_cannot_run_backwards() -> None:
    args = parse("run", "--start-date", "2026-11-05", "--end-date", "2026-11-02")
    with pytest.raises(SystemExit):
        cli._business_dates(args)


@pytest.mark.parametrize(
    "argv",
    [
        ("run", "--business-date", "02/11/2026"),
        ("run", "--max-reject-rate", "1.5"),
        ("generate", "--start-date", "2026-13-01"),
        ("deploy",),
    ],
)
def test_invalid_arguments_are_rejected(argv: tuple[str, ...]) -> None:
    with pytest.raises(SystemExit):
        parse(*argv)


def test_generate_command_writes_a_landing_zone(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    landing = tmp_path / "landing"
    code = cli.main(["generate", "--landing", str(landing), "--sites", "2", "--days", "2", "--seed", "3"])
    assert code == 0
    assert (landing / "_generator_manifest.json").exists()
    assert "business dates 2026-11-02 to 2026-11-03" in capsys.readouterr().out


def test_ratio_formatting() -> None:
    assert cli._ratio("25", "100", 100) == "25.00"
    assert cli._ratio(Decimal("1"), 3) == "0.33"
    assert cli._ratio("2", "3") == "0.67"
    assert cli._ratio("5", "0") == "n/a"
