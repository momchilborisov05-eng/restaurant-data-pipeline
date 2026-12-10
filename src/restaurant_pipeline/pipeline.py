"""Run the pipeline for one or more business dates: bronze -> silver -> gold (-> SQL Server).

For every business date the steps are:

1. build silver orders, order lines and shifts from all of bronze (so late files and
   re-sent records are taken into account) and keep only that date;
2. run the silver data-quality checks;
3. build the gold facts for the date and reconcile them with silver;
4. stop with ``DataQualityError`` if any ERROR check failed, before anything is written;
5. overwrite the date's partitions in silver and gold.

Because step 5 replaces whole date partitions, running the same date twice gives the
same tables. Dimensions are small full snapshots and are rewritten on every run.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from restaurant_pipeline import quality
from restaurant_pipeline.bronze import FEEDS, IngestResult, arrival_folders, ingest, load_bronze
from restaurant_pipeline.config import (
    CALENDAR_END,
    CALENDAR_START,
    DEFAULT_MAX_REJECT_RATE,
    LakePaths,
    LandingPaths,
)
from restaurant_pipeline.gold import (
    build_dim_date,
    build_dim_role,
    build_dim_site,
    build_fact_daily_site_kpis,
    build_fact_labour_by_role,
)
from restaurant_pipeline.lake import overwrite_partition, overwrite_table
from restaurant_pipeline.quality import CheckResult
from restaurant_pipeline.silver import (
    Entity,
    build_silver_orders,
    build_silver_roles,
    build_silver_shifts,
    build_silver_sites,
)

SILVER_TABLES = ("orders", "order_lines", "shifts", "rejects")
GOLD_FACTS = ("fact_daily_site_kpis", "fact_labour_by_role")
GOLD_DIMENSIONS = ("dim_site", "dim_role", "dim_date")


@dataclass
class DateReport:
    business_date: date
    silver_rows: dict[str, int]
    rejects: dict[str, dict[str, int]]
    superseded: dict[str, int]
    trimmed_shifts: int
    gold_rows: dict[str, int]
    gold_totals: dict[str, str]
    checks: list[CheckResult]
    seconds: float
    sql_load: list[dict[str, Any]] = field(default_factory=list)

    @property
    def warnings(self) -> list[CheckResult]:
        return [c for c in self.checks if c.severity is quality.Severity.WARNING and not c.passed]

    def as_dict(self) -> dict[str, Any]:
        return {
            "business_date": self.business_date.isoformat(),
            "silver_rows": self.silver_rows,
            "rejects": self.rejects,
            "superseded": self.superseded,
            "trimmed_shifts": self.trimmed_shifts,
            "gold_rows": self.gold_rows,
            "gold_totals": self.gold_totals,
            "checks": [c.as_dict() for c in self.checks],
            "seconds": round(self.seconds, 2),
            "sql_load": self.sql_load,
        }


@dataclass
class RunReport:
    run_id: str
    started_at: str
    ingest: IngestResult
    dates: list[DateReport] = field(default_factory=list)
    sql_dimensions: list[dict[str, Any]] = field(default_factory=list)
    finished_at: str | None = None
    seconds: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        ingest_data = asdict(self.ingest)
        ingest_data["arrival_dates"] = [d.isoformat() for d in self.ingest.arrival_dates]
        ingest_data["business_dates"] = [d.isoformat() for d in self.ingest.business_dates]
        return {
            "run_id": self.run_id,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "seconds": round(self.seconds, 2),
            "ingest": ingest_data,
            "sql_dimensions": self.sql_dimensions,
            "dates": [d.as_dict() for d in self.dates],
        }


# ---------------------------------------------------------------------------- helpers
def _count(frame: DataFrame) -> int:
    return int(frame.count())


def _sum(frame: DataFrame, column: str) -> Decimal | int:
    row = frame.agg(F.sum(column).alias("total")).first()
    value = row["total"] if row is not None else None
    if value is None:
        return 0
    return value if isinstance(value, Decimal) else int(value)


def _rejects_by_reason(rejects: DataFrame) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {entity.value: {} for entity in Entity}
    for row in rejects.groupBy("entity", "reason_code").count().orderBy("entity", "reason_code").collect():
        counts[row["entity"]][row["reason_code"]] = int(row["count"])
    return counts


def _site_ids(frame: DataFrame, condition: Any) -> list[str]:
    return [row["site_id"] for row in frame.filter(condition).select("site_id").distinct().collect()]


# ------------------------------------------------------------------------- dimensions
@dataclass(frozen=True)
class Dimensions:
    sites: DataFrame  # silver
    roles: DataFrame  # silver
    dim_site: DataFrame
    dim_role: DataFrame
    dim_date: DataFrame


def publish_dimensions(
    spark: SparkSession, lake: LakePaths, raw_sites: DataFrame, raw_roles: DataFrame
) -> Dimensions:
    """Clean reference data into silver and rewrite the three gold dimensions."""
    sites = build_silver_sites(raw_sites)
    roles = build_silver_roles(raw_roles)
    checks = [
        quality.unique_key("silver.sites", sites, ["site_id"]),
        quality.not_null("silver.sites", sites, ["site_id", "site_name"]),
        quality.unique_key("silver.roles", roles, ["role_code"]),
        quality.not_null("silver.roles", roles, ["role_code", "default_hourly_rate"]),
    ]
    quality.raise_on_errors(date.today(), checks)
    overwrite_table(sites, lake.silver("sites"))
    overwrite_table(roles, lake.silver("roles"))
    overwrite_table(build_dim_site(sites), lake.gold("dim_site"))
    overwrite_table(build_dim_role(roles), lake.gold("dim_role"))
    overwrite_table(build_dim_date(spark, CALENDAR_START, CALENDAR_END), lake.gold("dim_date"))
    return Dimensions(
        sites=spark.read.parquet(str(lake.silver("sites"))),
        roles=spark.read.parquet(str(lake.silver("roles"))),
        dim_site=spark.read.parquet(str(lake.gold("dim_site"))),
        dim_role=spark.read.parquet(str(lake.gold("dim_role"))),
        dim_date=spark.read.parquet(str(lake.gold("dim_date"))),
    )


# ------------------------------------------------------------------------ one date
def process_business_date(
    lake: LakePaths,
    pos_orders: DataFrame,
    shifts_bronze: DataFrame,
    dims: Dimensions,
    business_date: date,
    *,
    max_reject_rate: float = DEFAULT_MAX_REJECT_RATE,
) -> DateReport:
    """Build, check and publish silver and gold for one business date."""
    started = time.perf_counter()
    if not CALENDAR_START <= business_date <= CALENDAR_END:
        raise ValueError(f"{business_date} is outside dim_date ({CALENDAR_START} to {CALENDAR_END})")

    silver_orders = build_silver_orders(pos_orders, dims.sites, business_date)
    silver_shifts = build_silver_shifts(shifts_bronze, dims.sites, dims.roles, business_date)
    orders = silver_orders.orders.cache()
    lines = silver_orders.lines.cache()
    shifts = silver_shifts.shifts.cache()
    rejects = silver_orders.rejects.unionByName(silver_shifts.rejects).cache()
    try:
        silver_rows = {
            "orders": _count(orders),
            "order_lines": _count(lines),
            "shifts": _count(shifts),
            "rejects": _count(rejects),
        }
        reject_counts = _rejects_by_reason(rejects)
        superseded = {
            "order": _count(silver_orders.superseded),
            "shift": _count(silver_shifts.superseded),
        }
        trimmed = _count(shifts.filter(F.col("overlap_seconds_trimmed") > 0))

        def rejected(entity: Entity) -> int:
            return sum(reject_counts[entity.value].values())

        checks: list[CheckResult] = [
            quality.reject_rate("order", silver_rows["orders"], rejected(Entity.ORDER), max_reject_rate),
            quality.reject_rate(
                "order_line", silver_rows["order_lines"], rejected(Entity.ORDER_LINE), max_reject_rate
            ),
            quality.reject_rate("shift", silver_rows["shifts"], rejected(Entity.SHIFT), max_reject_rate),
            quality.unique_key("silver.orders", orders, ["order_id"]),
            quality.unique_key("silver.order_lines", lines, ["order_id", "line_no"]),
            quality.unique_key("silver.shifts", shifts, ["shift_id"]),
            quality.not_null("silver.orders", orders, ["order_id", "site_id", "opened_at", "covers"]),
            quality.not_null(
                "silver.shifts",
                shifts,
                ["shift_id", "site_id", "employee_id", "role_code", "clock_in", "clock_out", "labour_cost"],
            ),
            quality.no_orphans("order_lines.orders", lines, orders, ["order_id"]),
        ]

        daily = build_fact_daily_site_kpis(orders, lines, shifts).cache()
        by_role = build_fact_labour_by_role(shifts).cache()
        try:
            gold_rows = {"fact_daily_site_kpis": _count(daily), "fact_labour_by_role": _count(by_role)}
            closed_sale = (F.col("order_type") == "sale") & (F.col("status") == "closed")
            refund = F.col("order_type") == "refund"
            silver_net = Decimal(_sum(lines.filter(closed_sale), "net_amount")) - Decimal(
                _sum(lines.filter(refund), "net_amount")
            )
            gold_totals: dict[str, Decimal | int] = {
                name: _sum(daily, name)
                for name in ("order_count", "covers", "net_sales", "labour_hours", "labour_cost")
            }
            checks += [
                quality.unique_key("gold.fact_daily_site_kpis", daily, ["business_date", "site_id"]),
                quality.unique_key(
                    "gold.fact_labour_by_role", by_role, ["business_date", "site_id", "role_code"]
                ),
                quality.no_orphans("fact_daily_site_kpis.dim_site", daily, dims.dim_site, ["site_id"]),
                quality.no_orphans("fact_labour_by_role.dim_role", by_role, dims.dim_role, ["role_code"]),
                quality.equal_totals(
                    "reconcile.net_sales.gold_vs_silver", gold_totals["net_sales"], silver_net
                ),
                quality.equal_totals(
                    "reconcile.order_count.gold_vs_silver",
                    gold_totals["order_count"],
                    _count(orders.filter(closed_sale)),
                ),
                quality.equal_totals(
                    "reconcile.labour_cost.gold_vs_silver",
                    gold_totals["labour_cost"],
                    _sum(shifts, "labour_cost"),
                ),
                quality.equal_totals(
                    "reconcile.labour_cost.by_role_vs_daily",
                    _sum(by_role, "labour_cost"),
                    gold_totals["labour_cost"],
                ),
                quality.equal_totals(
                    "reconcile.labour_hours.by_role_vs_daily",
                    _sum(by_role, "labour_hours"),
                    gold_totals["labour_hours"],
                ),
            ]
            checks += quality.site_coverage(
                [row["site_id"] for row in dims.sites.select("site_id").collect()],
                _site_ids(daily, F.col("order_count") + F.col("void_count") > 0),
                _site_ids(daily, F.col("shift_count") > 0),
            )
            quality.raise_on_errors(business_date, checks)

            # Publish: every check passed, so replace this date's partitions.
            for name, frame in (
                ("orders", orders),
                ("order_lines", lines),
                ("shifts", shifts),
                ("rejects", rejects),
            ):
                overwrite_partition(
                    frame, lake.silver(name), "business_date", business_date, silver_rows[name]
                )
            overwrite_partition(
                daily,
                lake.gold("fact_daily_site_kpis"),
                "business_date",
                business_date,
                gold_rows["fact_daily_site_kpis"],
            )
            overwrite_partition(
                by_role,
                lake.gold("fact_labour_by_role"),
                "business_date",
                business_date,
                gold_rows["fact_labour_by_role"],
            )
        finally:
            daily.unpersist()
            by_role.unpersist()
    finally:
        for frame in (orders, lines, shifts, rejects):
            frame.unpersist()

    return DateReport(
        business_date=business_date,
        silver_rows=silver_rows,
        rejects=reject_counts,
        superseded=superseded,
        trimmed_shifts=trimmed,
        gold_rows=gold_rows,
        gold_totals={name: str(value) for name, value in gold_totals.items()},
        checks=checks,
        seconds=time.perf_counter() - started,
    )


# --------------------------------------------------------------------------- the run
@dataclass(frozen=True)
class RunOptions:
    business_dates: Sequence[date] = ()  # empty: every date touched by the ingested files
    arrival_date: date | None = None  # ingest only this landing folder (daily incremental run)
    arrivals_through: date | None = None  # ignore landing folders that arrived after this date
    max_reject_rate: float = DEFAULT_MAX_REJECT_RATE


class Loader(Protocol):
    """Pushes published gold tables to a warehouse (see ``warehouse.SqlServerLoader``)."""

    def load_dimensions(self, lake: LakePaths) -> list[dict[str, Any]]: ...

    def load_business_date(self, lake: LakePaths, business_date: date) -> list[dict[str, Any]]: ...


def run(
    spark: SparkSession,
    landing: LandingPaths,
    lake: LakePaths,
    options: RunOptions,
    *,
    loader: Loader | None = None,
    step_summary: bool = True,
) -> RunReport:
    """Ingest landing files into bronze, then build silver and gold date by date.

    With a ``loader``, each date is pushed to the warehouse right after it is published.
    """
    started = time.perf_counter()
    report = RunReport(
        run_id=f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}",
        started_at=datetime.now(UTC).isoformat(timespec="seconds"),
        ingest=ingest(
            spark,
            landing,
            lake,
            arrival_date=options.arrival_date,
            arrivals_through=options.arrivals_through,
        ),
    )
    bronze = load_bronze(spark, lake)
    visible_until = options.arrivals_through or options.arrival_date
    if visible_until is not None:
        # A run for an earlier arrival date sees only what had arrived by then, even if
        # bronze already holds later files (for example when replaying history).
        cutoff = F.col("arrival_date") <= F.lit(visible_until)
        pos_orders, shifts = bronze.pos_orders.filter(cutoff), bronze.shifts.filter(cutoff)
    else:
        pos_orders, shifts = bronze.pos_orders, bronze.shifts

    dims = publish_dimensions(spark, lake, bronze.sites, bronze.roles)
    if loader is not None:
        report.sql_dimensions = loader.load_dimensions(lake)

    dates = sorted(set(options.business_dates)) or report.ingest.business_dates
    for business_date in dates:
        date_report = process_business_date(
            lake, pos_orders, shifts, dims, business_date, max_reject_rate=options.max_reject_rate
        )
        if loader is not None:
            date_report.sql_load = loader.load_business_date(lake, business_date)
        report.dates.append(date_report)

    report.finished_at = datetime.now(UTC).isoformat(timespec="seconds")
    report.seconds = time.perf_counter() - started
    write_run_report(lake, report, step_summary=step_summary)
    return report


def arrival_dates(landing: LandingPaths) -> list[date]:
    return sorted({d for feed in FEEDS for d in arrival_folders(landing, feed.name)})


def replay(
    spark: SparkSession,
    landing: LandingPaths,
    lake: LakePaths,
    *,
    max_reject_rate: float = DEFAULT_MAX_REJECT_RATE,
    loader: Loader | None = None,
) -> list[RunReport]:
    """Process the landing folders one arrival date at a time, as a daily schedule would.

    Each run ingests one folder and reprocesses every business date that folder touched,
    so late and re-sent files correct the dates they belong to.
    """
    reports = [
        run(
            spark,
            landing,
            lake,
            RunOptions(arrival_date=arrived, max_reject_rate=max_reject_rate),
            loader=loader,
            step_summary=False,
        )
        for arrived in arrival_dates(landing)
    ]
    append_step_summary(replay_markdown(reports))
    return reports


def sql_changes(report: RunReport) -> dict[str, int]:
    """Rows inserted, updated and deleted in SQL Server by one run, over all tables."""
    changes = {"inserted": 0, "updated": 0, "deleted": 0}
    for item in report.sql_dimensions + [row for d in report.dates for row in d.sql_load]:
        for key in changes:
            changes[key] += int(item[key])
    return changes


def replay_markdown(reports: Sequence[RunReport]) -> str:
    lines = [
        "### Incremental replay, one landing folder per run",
        "",
        "| arrival date | files | bronze rows | business dates reprocessed "
        "| SQL inserted / updated / deleted | seconds |",
        "|---|---:|---:|---|---|---:|",
    ]
    for report in reports:
        arrived = ", ".join(d.isoformat() for d in report.ingest.arrival_dates) or "none"
        files = sum(v for k, v in report.ingest.files.items() if k in ("pos_orders", "shifts"))
        rows = sum(v for k, v in report.ingest.rows.items() if k in ("pos_orders", "shifts"))
        dates = ", ".join(d.business_date.isoformat() for d in report.dates) or "none"
        changes = sql_changes(report)
        sql = f"{changes['inserted']} / {changes['updated']} / {changes['deleted']}"
        lines.append(f"| {arrived} | {files} | {rows} | {dates} | {sql} | {report.seconds:.1f} |")
    total = sum(r.seconds for r in reports)
    lines += [
        "",
        f"{len(reports)} runs, {sum(len(r.dates) for r in reports)} date reprocessings, {total:.1f} s.",
    ]
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------- report
def summary_markdown(report: RunReport) -> str:
    lines = [
        f"### Pipeline run {report.run_id}",
        "",
        f"Ingested files: {report.ingest.files}, rows: {report.ingest.rows}. "
        f"Business dates processed: {len(report.dates)}. Total time: {report.seconds:.1f} s.",
        "",
        "| business date | orders | order lines | shifts | rejects | superseded | net sales | "
        "labour cost | gold rows | warnings | seconds |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|",
    ]
    for d in report.dates:
        warnings = ", ".join(f"{w.name}: {w.observed}" for w in d.warnings) or "none"
        lines.append(
            f"| {d.business_date} | {d.silver_rows['orders']} | {d.silver_rows['order_lines']} | "
            f"{d.silver_rows['shifts']} | {d.silver_rows['rejects']} | {sum(d.superseded.values())} | "
            f"{d.gold_totals['net_sales']} | {d.gold_totals['labour_cost']} | "
            f"{d.gold_rows['fact_daily_site_kpis']} | {warnings} | {d.seconds:.1f} |"
        )
    totals: dict[str, dict[str, int]] = {}
    for d in report.dates:
        for entity, reasons in d.rejects.items():
            for reason, count in reasons.items():
                totals.setdefault(entity, {}).setdefault(reason, 0)
                totals[entity][reason] += count
    lines += ["", "Rejects by reason:", ""]
    for entity, reasons in sorted(totals.items()):
        for reason, count in sorted(reasons.items()):
            lines.append(f"- {entity} {reason}: {count}")
    if report.sql_dimensions or any(d.sql_load for d in report.dates):
        merged: dict[str, dict[str, int]] = {}
        for item in report.sql_dimensions + [row for d in report.dates for row in d.sql_load]:
            stats = merged.setdefault(item["table"], {"staged": 0, "inserted": 0, "updated": 0, "deleted": 0})
            for key in stats:
                stats[key] += int(item[key])
        lines += ["", "SQL Server MERGE results (whole run):", ""]
        lines += [
            f"- {table}: {s['staged']} staged, {s['inserted']} inserted, {s['updated']} updated, "
            f"{s['deleted']} deleted"
            for table, s in sorted(merged.items())
        ]
    return "\n".join(lines) + "\n"


def append_step_summary(markdown: str) -> None:
    """Add a section to the GitHub Actions job summary when running in Actions."""
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if target:
        with open(target, "a", encoding="utf-8") as handle:
            handle.write(markdown + "\n")


def write_run_report(lake: LakePaths, report: RunReport, *, step_summary: bool = True) -> Path:
    lake.runs.mkdir(parents=True, exist_ok=True)
    path = lake.runs / f"{report.run_id}.json"
    path.write_text(json.dumps(report.as_dict(), indent=2) + "\n", encoding="utf-8")
    markdown = summary_markdown(report)
    (lake.runs / f"{report.run_id}.md").write_text(markdown, encoding="utf-8")
    if step_summary:
        append_step_summary(markdown)
    return path
