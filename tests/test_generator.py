from __future__ import annotations

import json
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from restaurant_pipeline.config import LandingPaths
from restaurant_pipeline.generator import GeneratorConfig, generate

CONFIG = GeneratorConfig(sites=3, days=4, start_date=date(2026, 11, 2), seed=7, late_files=1)


def files_by_name(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


@pytest.fixture(scope="module")
def landing(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("landing")
    generate(CONFIG, root)
    return root


def test_same_seed_gives_byte_identical_files(landing: Path, tmp_path: Path) -> None:
    generate(CONFIG, tmp_path / "again")
    assert files_by_name(landing) == files_by_name(tmp_path / "again")


def test_a_different_seed_gives_different_data(landing: Path, tmp_path: Path) -> None:
    other = GeneratorConfig(sites=3, days=4, start_date=CONFIG.start_date, seed=8, late_files=1)
    generate(other, tmp_path / "other")
    assert files_by_name(landing) != files_by_name(tmp_path / "other")


def test_refuses_to_write_into_a_non_empty_folder(landing: Path) -> None:
    with pytest.raises(FileExistsError):
        generate(CONFIG, landing)


def test_files_land_in_arrival_folders_after_their_business_date(landing: Path) -> None:
    paths = LandingPaths(landing)
    for feed in ("pos_orders", "shifts"):
        for folder in paths.feed(feed).iterdir():
            arrived = date.fromisoformat(folder.name.split("=", 1)[1])
            for file in folder.iterdir():
                stem = file.stem.split("_")
                business_date = date.fromisoformat(next(p for p in stem if p[:2] == "20"))
                lag = (arrived - business_date).days
                if file.stem.endswith("_late"):
                    assert lag == 3
                elif file.stem.endswith("_resend"):
                    assert lag == 2
                else:
                    assert lag == 1
    assert (paths.reference / "sites.csv").exists()
    assert (paths.reference / "roles.csv").exists()


def test_manifest_is_internally_consistent(landing: Path) -> None:
    manifest = json.loads(LandingPaths(landing).manifest.read_text(encoding="utf-8"))
    expected = manifest["expected"]
    by_date = expected["by_date"]
    assert sorted(by_date) == [
        (CONFIG.start_date + timedelta(days=i)).isoformat() for i in range(CONFIG.days)
    ]

    # Per-date counts add up to the run totals.
    assert sum(d["valid"]["order"] for d in by_date.values()) == expected["orders_valid"]
    assert sum(d["valid"]["order_line"] for d in by_date.values()) == expected["order_lines_valid"]
    assert sum(d["valid"]["shift"] for d in by_date.values()) == expected["shifts_valid"]
    for entity, reasons in expected["rejects"].items():
        for reason, count in reasons.items():
            assert sum(d["rejects"][entity].get(reason, 0) for d in by_date.values()) == count

    # Every kind of dirt the pipeline must handle is present in this small sample.
    assert expected["rejects"]["order"]
    assert expected["rejects"]["shift"]
    assert expected["superseded_orders"] > 0
    assert expected["superseded_shifts"] > 0

    # The expected KPIs obey the net sales identity.
    for sites in expected["daily_site_totals"].values():
        for totals in sites.values():
            net = Decimal(totals["gross_sales"]) - Decimal(totals["discount_amount"])
            assert Decimal(totals["net_sales"]) == net - Decimal(totals["refund_amount"])
