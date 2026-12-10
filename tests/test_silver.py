from __future__ import annotations

from collections import Counter
from datetime import date
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from restaurant_pipeline.silver import build_silver_orders, build_silver_shifts
from sample_data import (
    DAY,
    NEXT_DAY,
    bronze_orders,
    bronze_shifts,
    line,
    order,
    shift,
    silver_roles,
    silver_sites,
    write_pos_file,
    write_shift_file,
)


def reasons(rejects: DataFrame) -> Counter[tuple[str, str | None]]:
    return Counter((r["reason_code"], r["record_key"]) for r in rejects.collect())


# ------------------------------------------------------------------------- orders
def test_latest_version_of_an_order_wins(spark: SparkSession, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    first = write_pos_file(
        landing,
        NEXT_DAY,
        "pos_orders_S001_2026-11-02.jsonl",
        [order("O1", covers=2), order("O2"), order("O2")],  # O2 is an exact duplicate
    )
    resend = write_pos_file(
        landing,
        date(2026, 11, 4),
        "pos_orders_S001_2026-11-02_resend.jsonl",
        [order("O1", covers=4, updated_at="2026-11-02T21:00:00")],
    )
    bronze = bronze_orders(spark, [first, resend], tmp_path / "bronze")

    silver = build_silver_orders(bronze, silver_sites(spark), DAY)

    covers = {r["order_id"]: r["covers"] for r in silver.orders.collect()}
    assert covers == {"O1": 4, "O2": 2}
    assert silver.superseded.count() == 2
    assert silver.rejects.count() == 0
    assert silver.lines.count() == 4


def test_a_tie_on_updated_at_goes_to_the_later_arrival(spark: SparkSession, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    first = write_pos_file(landing, NEXT_DAY, "pos_orders_S001_2026-11-02.jsonl", [order("O1", covers=2)])
    later = write_pos_file(
        landing, date(2026, 11, 5), "pos_orders_S001_2026-11-02_late.jsonl", [order("O1", covers=3)]
    )
    bronze = bronze_orders(spark, [later, first], tmp_path / "bronze")
    orders = build_silver_orders(bronze, silver_sites(spark), DAY).orders.collect()
    assert [(r["order_id"], r["covers"], r["arrival_date"]) for r in orders] == [("O1", 3, date(2026, 11, 5))]


def test_bad_orders_and_lines_are_rejected_with_one_reason_each(spark: SparkSession, tmp_path: Path) -> None:
    records: list[dict[str, object] | str] = [
        '{"order_id": "BROKEN", "site_id": ',  # cut-off JSON
        order(None),
        order("UNKNOWN_SITE", site_id="S999"),
        order("BAD_TIME", opened_at="2026-11-02 19:00"),
        order("BAD_COVERS", covers="2.5"),
        order("BAD_TYPE", order_type="exchange"),
        order("REFUND_NO_ORIGINAL", order_type="refund", lines=[line(1, 1, "6.20")]),
        # No site and a bad timestamp: only the first rule broken is reported.
        order("TWO_PROBLEMS", site_id="", opened_at="yesterday"),
        order(
            "LINES",
            lines=[
                line(1, 2, "16.50"),
                line(2, 0, "4.00"),
                line(3, 1, "-4.00"),
                line(4, 1, "5.00", "9.00"),
                line(5, "1.5", "5.00"),
                line(None, 1, "5.00"),
            ],
        ),
    ]
    file = write_pos_file(tmp_path / "landing", NEXT_DAY, "pos_orders_S001_2026-11-02.jsonl", records)
    bronze = bronze_orders(spark, [file], tmp_path / "bronze")

    silver = build_silver_orders(bronze, silver_sites(spark), DAY)

    assert reasons(silver.rejects) == Counter(
        {
            ("MALFORMED_RECORD", None): 1,
            ("MISSING_KEY", None): 1,
            ("UNKNOWN_SITE", "UNKNOWN_SITE"): 1,
            ("BAD_TIMESTAMP", "BAD_TIME"): 1,
            ("INVALID_VALUE", "BAD_COVERS"): 1,
            ("INVALID_VALUE", "BAD_TYPE"): 1,
            ("REFUND_WITHOUT_ORIGINAL", "REFUND_NO_ORIGINAL"): 1,
            ("MISSING_KEY", "TWO_PROBLEMS"): 1,
            ("NON_POSITIVE_QUANTITY", "LINES#2"): 1,
            ("NEGATIVE_AMOUNT", "LINES#3"): 1,
            ("INVALID_VALUE", "LINES#4"): 1,
            ("INVALID_VALUE", "LINES#5"): 1,
            ("MISSING_KEY", "LINES#?"): 1,
        }
    )
    # Records with an unreadable timestamp are filed under the date in the file name.
    assert {r["business_date"] for r in silver.rejects.collect()} == {DAY}
    # The order with bad lines is kept, with only its good line.
    assert [r["order_id"] for r in silver.orders.collect()] == ["LINES"]
    kept = silver.lines.collect()
    assert [(r["line_no"], r["gross_amount"], r["net_amount"]) for r in kept] == [
        (1, Decimal("33.00"), Decimal("33.00"))
    ]


def test_trading_day_ends_at_five_in_the_morning(spark: SparkSession, tmp_path: Path) -> None:
    file = write_pos_file(
        tmp_path / "landing",
        NEXT_DAY,
        "pos_orders_S001_2026-11-02.jsonl",
        [
            order("LATE_NIGHT", opened_at="2026-11-03T04:59:59"),
            order("EARLY_MORNING", opened_at="2026-11-03T05:00:00"),
        ],
    )
    bronze = bronze_orders(spark, [file], tmp_path / "bronze")
    sites = silver_sites(spark)

    on_day = build_silver_orders(bronze, sites, DAY).orders.collect()
    on_next = build_silver_orders(bronze, sites, NEXT_DAY).orders.collect()
    assert [(r["order_id"], r["business_date"]) for r in on_day] == [("LATE_NIGHT", DAY)]
    assert [(r["order_id"], r["business_date"]) for r in on_next] == [("EARLY_MORNING", NEXT_DAY)]


# ------------------------------------------------------------------------- shifts
def test_overlapping_shifts_are_trimmed_or_rejected(spark: SparkSession, tmp_path: Path) -> None:
    file = write_shift_file(
        tmp_path / "landing",
        NEXT_DAY,
        "shifts_S001_2026-11-02.csv",
        [
            shift("A", "E1", "2026-11-02T10:00:00", "2026-11-02T16:00:00", break_minutes="0"),
            shift("B", "E1", "2026-11-02T15:00:00", "2026-11-02T20:00:00"),  # one hour overlaps A
            shift("C", "E1", "2026-11-02T11:00:00", "2026-11-02T12:00:00"),  # entirely inside A
            shift("D", "E2", "2026-11-02T15:00:00", "2026-11-02T20:00:00"),  # other employee
        ],
    )
    bronze = bronze_shifts(spark, [file], tmp_path / "bronze")

    silver = build_silver_shifts(bronze, silver_sites(spark), silver_roles(spark), DAY)

    rows = {r["shift_id"]: r for r in silver.shifts.collect()}
    assert sorted(rows) == ["A", "B", "D"]
    assert rows["A"]["paid_hours"] == Decimal("6.00")
    assert rows["A"]["labour_cost"] == Decimal("72.00")
    assert rows["B"]["overlap_seconds_trimmed"] == 3600
    assert rows["B"]["paid_hours"] == Decimal("3.50")  # 5h - 1h overlap - 30 min break
    assert rows["B"]["labour_cost"] == Decimal("42.00")
    assert rows["D"]["overlap_seconds_trimmed"] == 0
    assert rows["D"]["paid_hours"] == Decimal("4.50")
    assert reasons(silver.rejects) == Counter({("OVERLAPPING_SHIFT", "C"): 1})


def test_bad_shifts_are_rejected_and_missing_rates_use_the_role_default(
    spark: SparkSession, tmp_path: Path
) -> None:
    start = "2026-11-02T10:00:00"
    file = write_shift_file(
        tmp_path / "landing",
        NEXT_DAY,
        "shifts_S001_2026-11-02.csv",
        [
            shift("OK", "E1", start, "2026-11-02T14:30:00", hourly_rate=""),
            shift("NO_OUT", "E2", start, None),
            shift("BACKWARDS", "E3", start, "2026-11-02T09:00:00"),
            shift("TOO_LONG", "E4", start, "2026-11-03T03:00:01"),
            shift("NO_ROLE", "E5", start, "2026-11-02T12:00:00", role_code="DJ"),
            shift("NEG_RATE", "E6", start, "2026-11-02T12:00:00", hourly_rate="-1"),
            shift("BAD_BREAK", "E7", start, "2026-11-02T12:00:00", break_minutes="abc"),
            shift("NO_EMPLOYEE", "", start, "2026-11-02T12:00:00"),
            shift(None, "E8", start, "2026-11-02T12:00:00"),
        ],
        raw_lines=["TORN,S001,E9"],
    )
    bronze = bronze_shifts(spark, [file], tmp_path / "bronze")

    silver = build_silver_shifts(bronze, silver_sites(spark), silver_roles(spark), DAY)

    assert reasons(silver.rejects) == Counter(
        {
            ("MISSING_CLOCK_OUT", "NO_OUT"): 1,
            ("INVALID_SHIFT_INTERVAL", "BACKWARDS"): 1,
            ("SHIFT_TOO_LONG", "TOO_LONG"): 1,
            ("UNKNOWN_ROLE", "NO_ROLE"): 1,
            ("INVALID_VALUE", "NEG_RATE"): 1,
            ("INVALID_VALUE", "BAD_BREAK"): 1,
            ("MISSING_KEY", "NO_EMPLOYEE"): 1,
            ("MISSING_KEY", None): 1,
            ("MALFORMED_RECORD", None): 1,
        }
    )
    [ok] = silver.shifts.collect()
    assert ok["shift_id"] == "OK"
    assert ok["rate_source"] == "role_default"
    assert ok["hourly_rate"] == Decimal("12.75")
    assert ok["paid_hours"] == Decimal("4.00")
    assert ok["labour_cost"] == Decimal("51.00")
