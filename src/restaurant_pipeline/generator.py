"""Deterministic synthetic data for restaurant sites: POS orders, staff shifts, reference data.

The same seed always produces byte-identical files. Dirt is injected on purpose
(duplicates, resent corrections, missing keys, bad timestamps, negative quantities,
malformed JSON, missed clock-outs, overlapping shifts, late and missing files) and
every injected problem is applied to exactly one clean record, so the generator
knows the outcome the pipeline must produce.

That outcome is written to ``_generator_manifest.json``: expected rejects per reason
code, expected silver row counts and expected daily totals computed here in plain
Python with ``Decimal``. The end-to-end tests compare the Spark results against it,
so the KPI logic is checked by a second, independent implementation.
"""

from __future__ import annotations

import csv
import json
import random
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

from restaurant_pipeline.config import LandingPaths

CENT = Decimal("0.01")


@dataclass(frozen=True)
class Site:
    site_id: str
    site_name: str
    city: str
    region: str
    seats: int
    opened_on: date


@dataclass(frozen=True)
class Role:
    role_code: str
    role_name: str
    department: str
    default_hourly_rate: Decimal


SITES: tuple[Site, ...] = (
    Site("S001", "Harbour Kitchen", "London", "London", 120, date(2019, 3, 1)),
    Site("S002", "The Copper Pot", "Manchester", "North West", 90, date(2020, 6, 15)),
    Site("S003", "Riverside Grill", "Bristol", "South West", 80, date(2021, 4, 1)),
    Site("S004", "Old Mill Tavern", "Leeds", "Yorkshire", 110, date(2018, 9, 10)),
    Site("S005", "Market Street Deli", "Edinburgh", "Scotland", 60, date(2022, 2, 1)),
    Site("S006", "Canal Side Bistro", "Birmingham", "Midlands", 75, date(2023, 5, 20)),
    Site("S007", "Castle Yard", "Cardiff", "Wales", 70, date(2024, 8, 1)),
    Site("S008", "Northgate Diner", "Newcastle", "North East", 85, date(2021, 11, 5)),
)

ROLES: tuple[Role, ...] = (
    Role("MANAGER", "Shift manager", "management", Decimal("18.40")),
    Role("CHEF", "Chef", "back_of_house", Decimal("16.50")),
    Role("COOK", "Line cook", "back_of_house", Decimal("14.20")),
    Role("KP", "Kitchen porter", "back_of_house", Decimal("12.80")),
    Role("SERVER", "Server", "front_of_house", Decimal("12.75")),
    Role("BARTENDER", "Bartender", "front_of_house", Decimal("13.10")),
    Role("HOST", "Host", "front_of_house", Decimal("12.75")),
)
ROLE_RATES = {role.role_code: role.default_hourly_rate for role in ROLES}

# item_id, name, category, price (GBP, VAT inclusive)
MENU: tuple[tuple[str, str, str, Decimal], ...] = (
    ("F001", "Fish and chips", "food", Decimal("16.50")),
    ("F002", "Steak frites", "food", Decimal("24.00")),
    ("F003", "Chicken burger", "food", Decimal("15.25")),
    ("F004", "Mushroom risotto", "food", Decimal("14.75")),
    ("F005", "Caesar salad", "food", Decimal("11.95")),
    ("F006", "Soup of the day", "food", Decimal("7.50")),
    ("F007", "Sunday roast", "food", Decimal("19.95")),
    ("F008", "Halloumi wrap", "food", Decimal("10.50")),
    ("D001", "Sticky toffee pudding", "dessert", Decimal("7.95")),
    ("D002", "Chocolate brownie", "dessert", Decimal("6.95")),
    ("B001", "House lager pint", "drink", Decimal("6.20")),
    ("B002", "Glass of red wine", "drink", Decimal("8.40")),
    ("B003", "Gin and tonic", "drink", Decimal("9.50")),
    ("B004", "Soft drink", "drink", Decimal("3.40")),
    ("B005", "Flat white", "drink", Decimal("3.60")),
    ("B006", "Sparkling water", "drink", Decimal("2.95")),
)

WEEKDAY_DEMAND = (0.70, 0.75, 0.85, 0.95, 1.25, 1.40, 1.10)  # Monday .. Sunday

# Per clean sale order: probability of each injected problem (exclusive bands).
ORDER_DIRT: tuple[tuple[str, float], ...] = (
    ("missing_order_id", 0.003),
    ("missing_site_id", 0.002),
    ("unknown_site", 0.002),
    ("bad_timestamp", 0.004),
    ("non_positive_quantity", 0.006),
    ("exact_duplicate", 0.010),
    ("updated_version", 0.006),
)
SHIFT_DIRT: tuple[tuple[str, float], ...] = (
    ("missing_clock_out", 0.012),
    ("bad_timestamp", 0.008),
    ("invalid_interval", 0.006),
    ("too_long", 0.006),
    ("unknown_role", 0.006),
    ("exact_duplicate", 0.015),
    ("corrected_version", 0.012),
)
MALFORMED_FILE_PROBABILITY = 0.25
ORPHAN_REFUND_PROBABILITY = 0.08
OVERLAP_PROBABILITY = 0.20
REFUND_PROBABILITY = 0.012
VOID_PROBABILITY = 0.025
BLANK_RATE_PROBABILITY = 0.15
LATE_SHARE = 0.25


@dataclass(frozen=True)
class GeneratorConfig:
    sites: int = 6
    days: int = 14
    start_date: date = date(2026, 11, 2)
    seed: int = 42
    late_files: int = 2

    def __post_init__(self) -> None:
        if not 1 <= self.sites <= len(SITES):
            raise ValueError(f"sites must be between 1 and {len(SITES)}")
        if self.days < 2:
            raise ValueError("days must be at least 2")
        if self.late_files < 0:
            raise ValueError("late_files cannot be negative")

    @property
    def business_dates(self) -> list[date]:
        return [self.start_date + timedelta(days=i) for i in range(self.days)]


@dataclass
class DailyTotals:
    """Expected gold measures for one site on one business date."""

    order_count: int = 0
    covers: int = 0
    gross_sales: Decimal = Decimal("0.00")
    discount_amount: Decimal = Decimal("0.00")
    refund_amount: Decimal = Decimal("0.00")
    void_count: int = 0
    void_amount: Decimal = Decimal("0.00")
    shift_count: int = 0
    labour_hours: Decimal = Decimal("0.00")
    labour_cost: Decimal = Decimal("0.00")

    @property
    def net_sales(self) -> Decimal:
        return self.gross_sales - self.discount_amount - self.refund_amount

    def as_json(self) -> dict[str, Any]:
        data = {k: (str(v) if isinstance(v, Decimal) else v) for k, v in asdict(self).items()}
        data["net_sales"] = str(self.net_sales)
        return data


ENTITIES = ("order", "order_line", "shift")


def _entity_counters() -> dict[str, Counter[str]]:
    return {entity: Counter() for entity in ENTITIES}


@dataclass
class Expected:
    orders_valid: int = 0
    order_lines_valid: int = 0
    shifts_valid: int = 0
    superseded_orders: int = 0
    superseded_shifts: int = 0
    trimmed_shifts: int = 0
    rejects: dict[str, Counter[str]] = field(default_factory=_entity_counters)
    # Per business date: accepted records per entity, and rejects per entity and reason code.
    valid_by_date: dict[date, Counter[str]] = field(default_factory=lambda: defaultdict(Counter))
    rejects_by_date: dict[date, dict[str, Counter[str]]] = field(
        default_factory=lambda: defaultdict(_entity_counters)
    )
    totals: dict[tuple[date, str], DailyTotals] = field(default_factory=lambda: defaultdict(DailyTotals))

    def reject(self, entity: str, reason: str, day: date) -> None:
        self.rejects[entity][reason] += 1
        self.rejects_by_date[day][entity][reason] += 1

    def accept(self, entity: str, day: date) -> None:
        self.valid_by_date[day][entity] += 1


@dataclass
class GenerationResult:
    config: GeneratorConfig
    files_written: int
    pos_order_rows: int
    shift_rows: int
    expected: Expected
    late_files: list[str]
    missing_pos_files: list[str]
    missing_shift_files: list[str]


def _fmt_ts(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%S")


def _money(value: Decimal) -> float:
    # JSON numbers, as a real POS export would send them. Two decimals always round-trip.
    return float(value.quantize(CENT))


def _pick_band(rng: random.Random, bands: tuple[tuple[str, float], ...]) -> str | None:
    draw = rng.random()
    upper = 0.0
    for name, probability in bands:
        upper += probability
        if draw < upper:
            return name
    return None


def _order_minute(rng: random.Random) -> int:
    """Minutes after midnight of the business date; values past 1440 are after midnight."""
    bucket = rng.random()
    if bucket < 0.30:
        return rng.randint(11 * 60 + 30, 14 * 60 + 30)  # lunch
    if bucket < 0.33:
        return rng.randint(14 * 60 + 31, 17 * 60 + 29)  # afternoon
    if bucket < 0.93:
        return rng.randint(17 * 60 + 30, 22 * 60 + 30)  # dinner
    return rng.randint(22 * 60 + 31, 25 * 60 + 30)  # late trade, up to 01:30


@dataclass
class _Order:
    record: dict[str, Any]  # the version written to the main POS file
    business_date: date
    site_id: str
    dirt: str | None = None
    winner: dict[str, Any] | None = None  # a later version that must replace ``record``

    @property
    def lines(self) -> list[dict[str, Any]]:
        lines: list[dict[str, Any]] = self.record["lines"]
        return lines

    @property
    def final(self) -> dict[str, Any]:
        return self.winner if self.winner is not None else self.record


def _line_values(line: dict[str, Any]) -> tuple[Decimal, Decimal]:
    gross = Decimal(str(line["unit_price"])) * int(line["quantity"])
    return gross.quantize(CENT), Decimal(str(line["discount_amount"])).quantize(CENT)


class _Generator:
    def __init__(self, config: GeneratorConfig, landing: LandingPaths) -> None:
        self.config = config
        self.landing = landing
        self.rng = random.Random(config.seed)
        self.sites = SITES[: config.sites]
        self.expected = Expected()
        self.files_written = 0
        self.pos_rows = 0
        self.shift_rows = 0
        self.employees = self._build_employees()
        dates = config.business_dates
        pairs = [(site.site_id, day) for day in dates for site in self.sites]
        special = self.rng.sample(pairs, k=min(len(pairs), config.late_files + 2))
        self.late_pairs = set(special[: config.late_files])
        self.missing_pos = {special[config.late_files]} if len(special) > config.late_files else set()
        self.missing_shifts = (
            {special[config.late_files + 1]} if len(special) > config.late_files + 1 else set()
        )

    # ----------------------------------------------------------------- employees
    def _build_employees(self) -> dict[str, dict[str, list[tuple[str, Decimal]]]]:
        """Per site and role, a pool of (employee_id, personal hourly rate)."""
        pools: dict[str, dict[str, list[tuple[str, Decimal]]]] = {}
        for site in self.sites:
            counter = 0
            pools[site.site_id] = {}
            for role in ROLES:
                pool: list[tuple[str, Decimal]] = []
                for _ in range(8):
                    counter += 1
                    premium = Decimal(self.rng.choice(["0.00", "0.00", "0.25", "0.50", "1.00"]))
                    pool.append((f"{site.site_id}-E{counter:03d}", role.default_hourly_rate + premium))
                pools[site.site_id][role.role_code] = pool
        return pools

    # -------------------------------------------------------------------- orders
    def _make_lines(self, channel: str, covers: int) -> list[dict[str, Any]]:
        count = (
            max(1, min(8, covers + self.rng.randint(0, 2)))
            if channel == "dine_in"
            else self.rng.randint(1, 3)
        )
        lines = []
        for line_no in range(1, count + 1):
            item_id, name, category, price = self.rng.choice(MENU)
            quantity = 1 if self.rng.random() < 0.8 else self.rng.randint(2, 3)
            discount = Decimal("0.00")
            if self.rng.random() < 0.08:
                share = Decimal(self.rng.choice(["0.10", "0.20"]))
                discount = (price * quantity * share).quantize(CENT, ROUND_HALF_UP)
            lines.append(
                {
                    "line_no": line_no,
                    "item_id": item_id,
                    "item_name": name,
                    "category": category,
                    "quantity": quantity,
                    "unit_price": _money(price),
                    "discount_amount": _money(discount),
                }
            )
        return lines

    def _sale_orders(self, site: Site, day: date) -> list[_Order]:
        demand = WEEKDAY_DEMAND[day.weekday()]
        count = round(site.seats * 0.85 * demand * self.rng.uniform(0.9, 1.1))
        midnight = datetime(day.year, day.month, day.day)
        minutes = sorted(_order_minute(self.rng) for _ in range(count))
        orders = []
        for seq, minute in enumerate(minutes, start=1):
            opened = midnight + timedelta(minutes=minute, seconds=self.rng.randint(0, 59))
            channel_draw = self.rng.random()
            channel = "dine_in" if channel_draw < 0.70 else "takeaway" if channel_draw < 0.88 else "delivery"
            covers = self.rng.choice([1, 2, 2, 2, 3, 4, 4, 5, 6]) if channel == "dine_in" else 0
            duration = self.rng.randint(25, 95) if channel == "dine_in" else self.rng.randint(4, 18)
            voided = self.rng.random() < VOID_PROBABILITY
            closed = opened + timedelta(minutes=self.rng.randint(1, 5) if voided else duration)
            record = {
                "order_id": f"{site.site_id}-{day:%Y%m%d}-{seq:04d}",
                "site_id": site.site_id,
                "order_type": "sale",
                "status": "voided" if voided else "closed",
                "channel": channel,
                "opened_at": _fmt_ts(opened),
                "closed_at": _fmt_ts(closed),
                "covers": covers,
                "refund_of_order_id": None,
                "updated_at": _fmt_ts(closed),
                "lines": self._make_lines(channel, covers),
            }
            orders.append(_Order(record, day, site.site_id))
        return orders

    def _refund(self, original: _Order, refund_id: str, cutoff: datetime) -> _Order:
        closed_at = datetime.fromisoformat(original.record["closed_at"])
        refunded_at = min(closed_at + timedelta(minutes=self.rng.randint(10, 60)), cutoff)
        line = dict(self.rng.choice(original.lines))
        line["line_no"] = 1
        record = {
            "order_id": refund_id,
            "site_id": original.site_id,
            "order_type": "refund",
            "status": "closed",
            "channel": original.record["channel"],
            "opened_at": _fmt_ts(refunded_at),
            "closed_at": _fmt_ts(refunded_at),
            "covers": 0,
            "refund_of_order_id": original.record["order_id"],
            "updated_at": _fmt_ts(refunded_at),
            "lines": [line],
        }
        return _Order(record, original.business_date, original.site_id)

    def _site_day_orders(self, site: Site, day: date) -> None:
        orders = self._sale_orders(site, day)
        cutoff = datetime(day.year, day.month, day.day) + timedelta(hours=28, minutes=30)  # 04:30 next day
        refunds: list[_Order] = []
        refunded: set[str] = set()
        for order in orders:
            if order.record["status"] == "closed" and self.rng.random() < REFUND_PROBABILITY:
                refund_id = f"{site.site_id}-{day:%Y%m%d}-R{len(refunds) + 1:03d}"
                refunds.append(self._refund(order, refund_id, cutoff))
                refunded.add(order.record["order_id"])

        # Injected problems, at most one per clean closed sale order.
        clean_pool = [
            o for o in orders if o.record["status"] == "closed" and o.record["order_id"] not in refunded
        ]
        resend: list[dict[str, Any]] = []
        for order in clean_pool:
            order.dirt = _pick_band(self.rng, ORDER_DIRT)
            self._apply_order_dirt(order, day, resend)

        main_rows: list[str] = []
        late_rows: list[str] = []
        pristine = [o for o in clean_pool if o.dirt is None]
        malformed: _Order | None = None
        if pristine and self.rng.random() < MALFORMED_FILE_PROBABILITY:
            malformed = self.rng.choice(pristine)
            malformed.dirt = "malformed"
            pristine.remove(malformed)
        late_ids: set[str] = set()
        if (site.site_id, day) in self.late_pairs and pristine:
            late_ids = {
                o.record["order_id"]
                for o in self.rng.sample(pristine, k=max(1, int(len(pristine) * LATE_SHARE)))
            }

        orphan: _Order | None = None
        if self.rng.random() < ORPHAN_REFUND_PROBABILITY:
            source = self.rng.choice(orders)
            orphan = self._refund(source, f"{site.site_id}-{day:%Y%m%d}-R9{len(refunds) + 1:02d}", cutoff)
            orphan.record["refund_of_order_id"] = None
            orphan.dirt = "refund_without_original"

        for order in [*orders, *refunds, *([orphan] if orphan else [])]:
            text = json.dumps(order.record, separators=(",", ":"))
            if order.dirt == "malformed":
                text = text[: len(text) // 2]  # truncated write: not valid JSON
            (late_rows if order.record["order_id"] in late_ids else main_rows).append(text)
            self._record_order_outcome(order)

        arrival = day + timedelta(days=1)
        self._write_lines(
            "pos_orders", arrival, f"pos_orders_{site.site_id}_{day.isoformat()}.jsonl", main_rows
        )
        if resend:
            resend_rows = [json.dumps(r, separators=(",", ":")) for r in resend]
            name = f"pos_orders_{site.site_id}_{day.isoformat()}_resend.jsonl"
            self._write_lines("pos_orders", day + timedelta(days=2), name, resend_rows)
        if late_rows:
            name = f"pos_orders_{site.site_id}_{day.isoformat()}_late.jsonl"
            self._write_lines("pos_orders", day + timedelta(days=3), name, late_rows)

    def _apply_order_dirt(self, order: _Order, day: date, resend: list[dict[str, Any]]) -> None:
        record = order.record
        if order.dirt == "missing_order_id":
            record["order_id"] = None
        elif order.dirt == "missing_site_id":
            record["site_id"] = ""
        elif order.dirt == "unknown_site":
            record["site_id"] = "S999"
        elif order.dirt == "bad_timestamp":
            opened = datetime.fromisoformat(record["opened_at"])
            record["opened_at"] = self.rng.choice(
                [
                    opened.strftime("%d/%m/%Y %H:%M"),
                    opened.strftime("%Y-%m-%d %H:%M"),
                    f"{day:%Y-%m}-32T19:00:00",
                ]
            )
        elif order.dirt == "non_positive_quantity":
            line = self.rng.choice(order.lines)
            line["quantity"] = self.rng.choice([0, -1, -2])
        elif order.dirt == "exact_duplicate":
            resend.append(json.loads(json.dumps(record)))
        elif order.dirt == "updated_version":
            updated = json.loads(json.dumps(record))
            updated["updated_at"] = _fmt_ts(datetime.fromisoformat(record["updated_at"]) + timedelta(hours=2))
            if record["channel"] == "dine_in":
                updated["covers"] = record["covers"] + 1
            else:
                extra = self._make_lines("takeaway", 0)[0]
                extra["line_no"] = len(updated["lines"]) + 1
                updated["lines"].append(extra)
            resend.append(updated)
            order.winner = updated  # the later version is the one that must win

    def _record_order_outcome(self, order: _Order) -> None:
        exp = self.expected
        reason = {
            "missing_order_id": "MISSING_KEY",
            "missing_site_id": "MISSING_KEY",
            "unknown_site": "UNKNOWN_SITE",
            "bad_timestamp": "BAD_TIMESTAMP",
            "malformed": "MALFORMED_RECORD",
            "refund_without_original": "REFUND_WITHOUT_ORIGINAL",
        }.get(order.dirt or "")
        if reason:
            exp.reject("order", reason, order.business_date)
            return
        if order.dirt in ("exact_duplicate", "updated_version"):
            exp.superseded_orders += 1
        exp.orders_valid += 1
        exp.accept("order", order.business_date)
        totals = exp.totals[(order.business_date, order.site_id)]
        record = order.final
        is_sale = record["order_type"] == "sale"
        if is_sale and record["status"] == "closed":
            totals.order_count += 1
            totals.covers += int(record["covers"])
        elif is_sale:
            totals.void_count += 1
        for line in record["lines"]:
            if int(line["quantity"]) <= 0:
                exp.reject("order_line", "NON_POSITIVE_QUANTITY", order.business_date)
                continue
            exp.order_lines_valid += 1
            exp.accept("order_line", order.business_date)
            gross, discount = _line_values(line)
            if is_sale and record["status"] == "closed":
                totals.gross_sales += gross
                totals.discount_amount += discount
            elif is_sale:
                totals.void_amount += gross - discount
            else:
                totals.refund_amount += gross - discount

    # -------------------------------------------------------------------- shifts
    def _roster(self, site: Site, day: date) -> list[tuple[str, tuple[int, int]]]:
        scale = site.seats / 100 * WEEKDAY_DEMAND[day.weekday()]
        needs = {
            "MANAGER": 2,
            "CHEF": 1 + (scale > 1.1),
            "COOK": max(1, round(2 * scale)),
            "KP": max(1, round(1.3 * scale)),
            "SERVER": max(2, round(4 * scale)),
            "BARTENDER": max(1, round(1.5 * scale)),
            "HOST": 1 if scale > 0.9 else 0,
        }
        patterns = [
            (10 * 60, 16 * 60 + 30),
            (11 * 60 + 30, 20 * 60),
            (16 * 60 + 30, 23 * 60 + 45),
            (17 * 60, 24 * 60 + 30),
        ]
        roster: list[tuple[str, tuple[int, int]]] = []
        for role_code, count in needs.items():
            for i in range(int(count)):
                roster.append((role_code, patterns[(i + len(roster)) % len(patterns)]))
        return roster

    def _site_day_shifts(self, site: Site, day: date) -> None:
        if (site.site_id, day) in self.missing_shifts:
            return  # the time-and-attendance export for this site and day never arrives
        midnight = datetime(day.year, day.month, day.day)
        rows: list[dict[str, Any]] = []
        clean: list[dict[str, Any]] = []
        used: dict[str, set[str]] = defaultdict(set)
        for n, (role_code, (start_min, end_min)) in enumerate(self._roster(site, day), start=1):
            pool = [e for e in self.employees[site.site_id][role_code] if e[0] not in used[role_code]]
            employee_id, rate = self.rng.choice(pool)
            used[role_code].add(employee_id)
            clock_in = midnight + timedelta(
                minutes=start_min + self.rng.randint(-12, 12), seconds=self.rng.randint(0, 59)
            )
            clock_out = midnight + timedelta(
                minutes=end_min + self.rng.randint(-10, 15), seconds=self.rng.randint(0, 59)
            )
            hours = (clock_out - clock_in).total_seconds() / 3600
            break_minutes = self.rng.choice([30, 30, 45]) if hours > 6 else 0
            blank_rate = self.rng.random() < BLANK_RATE_PROBABILITY
            row = {
                "shift_id": f"SH-{site.site_id}-{day:%Y%m%d}-{n:03d}",
                "site_id": site.site_id,
                "employee_id": employee_id,
                "role_code": role_code,
                "clock_in": _fmt_ts(clock_in),
                "clock_out": _fmt_ts(clock_out),
                "break_minutes": str(break_minutes),
                "hourly_rate": "" if blank_rate else str(rate),
                "updated_at": _fmt_ts(clock_out + timedelta(minutes=5)),
            }
            dirt = _pick_band(self.rng, SHIFT_DIRT)
            rows.extend(self._apply_shift_dirt(row, dirt, clock_in))
            if dirt is None:
                clean.append(row)
            elif dirt in ("exact_duplicate", "corrected_version"):
                self.expected.superseded_shifts += 1
                self._record_valid_shift(rows[-1], day, trim_seconds=0)
            else:
                self.expected.reject("shift", self._shift_reason(dirt), day)

        overlaps: list[dict[str, Any]] = []
        if clean and self.rng.random() < OVERLAP_PROBABILITY:
            base = self.rng.choice(clean)
            base_in = datetime.fromisoformat(base["clock_in"])
            base_out = datetime.fromisoformat(base["clock_out"])
            extra = dict(base, shift_id=f"{base['shift_id']}-X", break_minutes="0")
            if self.rng.random() < 0.5:  # double clock-in fully inside the first shift
                extra["clock_in"] = _fmt_ts(base_in + timedelta(hours=1))
                extra["clock_out"] = _fmt_ts(base_out - timedelta(hours=1))
                self.expected.reject("shift", "OVERLAPPING_SHIFT", day)
            else:  # second shift starts an hour before the first one ends
                extra_in = base_out - timedelta(hours=1)
                extra["clock_in"] = _fmt_ts(extra_in)
                extra["clock_out"] = _fmt_ts(base_out + timedelta(hours=2))
                self.expected.trimmed_shifts += 1
                self._record_valid_shift(extra, day, trim_seconds=3600)
            extra["updated_at"] = _fmt_ts(datetime.fromisoformat(extra["clock_out"]) + timedelta(minutes=5))
            overlaps.append(extra)
        for row in clean:
            self._record_valid_shift(row, day, trim_seconds=0)
        rows.extend(overlaps)
        self._write_csv(day + timedelta(days=1), f"shifts_{site.site_id}_{day.isoformat()}.csv", rows)

    def _apply_shift_dirt(
        self, row: dict[str, Any], dirt: str | None, clock_in: datetime
    ) -> list[dict[str, Any]]:
        if dirt == "missing_clock_out":
            row["clock_out"] = ""
        elif dirt == "bad_timestamp":
            row["clock_in"] = self.rng.choice(
                [clock_in.strftime("%d/%m/%Y %H:%M"), clock_in.strftime("%H:%M")]
            )
        elif dirt == "invalid_interval":
            row["clock_out"] = _fmt_ts(clock_in - timedelta(minutes=30))
        elif dirt == "too_long":
            row["clock_out"] = _fmt_ts(clock_in + timedelta(hours=19))
        elif dirt == "unknown_role":
            row["role_code"] = "DJ"
        elif dirt == "exact_duplicate":
            return [row, dict(row)]
        elif dirt == "corrected_version":
            corrected = dict(row)
            new_out = datetime.fromisoformat(row["clock_out"]) + timedelta(
                minutes=self.rng.choice([-15, -10, 10, 20, 30])
            )
            corrected["clock_out"] = _fmt_ts(new_out)
            corrected["updated_at"] = _fmt_ts(new_out + timedelta(hours=8))
            return [row, corrected]
        return [row]

    @staticmethod
    def _shift_reason(dirt: str) -> str:
        return {
            "missing_clock_out": "MISSING_CLOCK_OUT",
            "bad_timestamp": "BAD_TIMESTAMP",
            "invalid_interval": "INVALID_SHIFT_INTERVAL",
            "too_long": "SHIFT_TOO_LONG",
            "unknown_role": "UNKNOWN_ROLE",
        }[dirt]

    def _record_valid_shift(self, row: dict[str, Any], day: date, trim_seconds: int) -> None:
        clock_in = datetime.fromisoformat(row["clock_in"])
        clock_out = datetime.fromisoformat(row["clock_out"])
        paid_seconds = max(
            0, int((clock_out - clock_in).total_seconds()) - trim_seconds - int(row["break_minutes"]) * 60
        )
        hours = (Decimal(paid_seconds) / Decimal(3600)).quantize(CENT, ROUND_HALF_UP)
        rate = Decimal(row["hourly_rate"]) if row["hourly_rate"] else ROLE_RATES[row["role_code"]]
        totals = self.expected.totals[(day, row["site_id"])]
        totals.shift_count += 1
        totals.labour_hours += hours
        totals.labour_cost += (hours * rate).quantize(CENT, ROUND_HALF_UP)
        self.expected.shifts_valid += 1
        self.expected.accept("shift", day)

    # --------------------------------------------------------------------- files
    def _write_lines(self, feed: str, arrival: date, name: str, rows: list[str]) -> None:
        folder = self.landing.arrival(feed, arrival)
        folder.mkdir(parents=True, exist_ok=True)
        with (folder / name).open("w", encoding="utf-8", newline="\n") as handle:
            for row in rows:
                handle.write(row + "\n")
        self.files_written += 1
        self.pos_rows += len(rows)

    def _write_csv(self, arrival: date, name: str, rows: list[dict[str, Any]]) -> None:
        folder = self.landing.arrival("shifts", arrival)
        folder.mkdir(parents=True, exist_ok=True)
        with (folder / name).open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        self.files_written += 1
        self.shift_rows += len(rows)

    def _write_reference(self) -> None:
        folder = self.landing.reference
        folder.mkdir(parents=True, exist_ok=True)
        with (folder / "sites.csv").open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(["site_id", "site_name", "city", "region", "seats", "opened_on"])
            for s in self.sites:
                writer.writerow([s.site_id, s.site_name, s.city, s.region, s.seats, s.opened_on.isoformat()])
        with (folder / "roles.csv").open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(["role_code", "role_name", "department", "default_hourly_rate"])
            for r in ROLES:
                writer.writerow([r.role_code, r.role_name, r.department, str(r.default_hourly_rate)])

    # ----------------------------------------------------------------------- run
    def run(self) -> GenerationResult:
        self._write_reference()
        for day in self.config.business_dates:
            for site in self.sites:
                if (site.site_id, day) in self.missing_pos:
                    continue
                self._site_day_orders(site, day)
            for site in self.sites:
                self._site_day_shifts(site, day)
        return GenerationResult(
            config=self.config,
            files_written=self.files_written,
            pos_order_rows=self.pos_rows,
            shift_rows=self.shift_rows,
            expected=self.expected,
            late_files=sorted(f"{s}_{d.isoformat()}" for s, d in self.late_pairs),
            missing_pos_files=sorted(f"{s}_{d.isoformat()}" for s, d in self.missing_pos),
            missing_shift_files=sorted(f"{s}_{d.isoformat()}" for s, d in self.missing_shifts),
        )


def manifest_dict(result: GenerationResult) -> dict[str, Any]:
    exp = result.expected
    totals_by_date: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for (day, site_id), totals in sorted(exp.totals.items()):
        totals_by_date[day.isoformat()][site_id] = totals.as_json()
    by_date: dict[str, dict[str, Any]] = {}
    for day in result.config.business_dates:
        rejects = exp.rejects_by_date.get(day, _entity_counters())
        by_date[day.isoformat()] = {
            "valid": {entity: exp.valid_by_date.get(day, Counter())[entity] for entity in ENTITIES},
            "rejects": {
                entity: dict(sorted((k, v) for k, v in rejects[entity].items() if v)) for entity in ENTITIES
            },
        }
    return {
        "config": {
            "sites": result.config.sites,
            "days": result.config.days,
            "start_date": result.config.start_date.isoformat(),
            "seed": result.config.seed,
            "late_files": result.config.late_files,
        },
        "files_written": result.files_written,
        "pos_order_rows": result.pos_order_rows,
        "shift_rows": result.shift_rows,
        "late_files": result.late_files,
        "missing_pos_files": result.missing_pos_files,
        "missing_shift_files": result.missing_shift_files,
        "expected": {
            "orders_valid": exp.orders_valid,
            "order_lines_valid": exp.order_lines_valid,
            "shifts_valid": exp.shifts_valid,
            "superseded_orders": exp.superseded_orders,
            "superseded_shifts": exp.superseded_shifts,
            "trimmed_shifts": exp.trimmed_shifts,
            "rejects": {
                entity: dict(sorted((k, v) for k, v in c.items() if v)) for entity, c in exp.rejects.items()
            },
            "by_date": by_date,
            "daily_site_totals": totals_by_date,
        },
    }


def generate(config: GeneratorConfig, landing_root: Path) -> GenerationResult:
    """Write a full synthetic landing zone under ``landing_root`` and its manifest."""
    landing = LandingPaths(landing_root)
    if landing.root.exists() and any(landing.root.iterdir()):
        raise FileExistsError(f"{landing.root} is not empty; generate into a fresh folder")
    result = _Generator(config, landing).run()
    landing.manifest.write_text(
        json.dumps(manifest_dict(result), indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    return result
