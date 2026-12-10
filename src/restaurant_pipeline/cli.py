"""Command line entry point: ``rdp generate | run | replay | migrate | verify``."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

from restaurant_pipeline.config import DEFAULT_MAX_REJECT_RATE, LakePaths, LandingPaths, SqlServerSettings

DEFAULT_LANDING = Path("data/landing")
DEFAULT_LAKE = Path("data/lake")


def _date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"{value!r} is not a date in YYYY-MM-DD format") from error


def _rate(value: str) -> float:
    rate = float(value)
    if not 0 <= rate <= 1:
        raise argparse.ArgumentTypeError("the reject rate is a share between 0 and 1, for example 0.1")
    return rate


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="rdp", description="Restaurant sales and labour data pipeline.")
    commands = parser.add_subparsers(dest="command", required=True)

    def paths(sub: argparse.ArgumentParser, *, lake: bool = True) -> None:
        sub.add_argument("--landing", type=Path, default=DEFAULT_LANDING, help="landing zone folder")
        if lake:
            sub.add_argument("--lake", type=Path, default=DEFAULT_LAKE, help="lakehouse folder")

    generate = commands.add_parser("generate", help="write synthetic POS and shift files to the landing zone")
    paths(generate, lake=False)
    generate.add_argument("--sites", type=int, default=6)
    generate.add_argument("--days", type=int, default=14)
    generate.add_argument("--start-date", type=_date, default=date(2026, 11, 2))
    generate.add_argument("--seed", type=int, default=42)
    generate.add_argument("--late-files", type=int, default=2, help="POS files that arrive three days late")

    run = commands.add_parser("run", help="ingest landing files and build silver and gold for business dates")
    paths(run)
    run.add_argument(
        "--business-date",
        type=_date,
        action="append",
        default=[],
        help="business date to (re)process; repeat for several. Default: every date in the ingested files",
    )
    run.add_argument("--start-date", type=_date, help="first business date of a range")
    run.add_argument("--end-date", type=_date, help="last business date of a range (inclusive)")
    run.add_argument(
        "--arrival-date",
        type=_date,
        help="ingest only this landing folder and reprocess the business dates it touches (daily run)",
    )
    run.add_argument(
        "--arrivals-through", type=_date, help="ignore landing folders that arrived after this date"
    )
    run.add_argument("--max-reject-rate", type=_rate, default=DEFAULT_MAX_REJECT_RATE)
    run.add_argument("--load-sql", action="store_true", help="merge each published date into SQL Server")
    run.add_argument(
        "--expect-no-changes",
        action="store_true",
        help="with --load-sql: fail if the run inserted, updated or deleted any warehouse row",
    )

    replay = commands.add_parser("replay", help="process every landing folder in arrival order, one run each")
    paths(replay)
    replay.add_argument("--max-reject-rate", type=_rate, default=DEFAULT_MAX_REJECT_RATE)
    replay.add_argument("--load-sql", action="store_true")

    migrate = commands.add_parser("migrate", help="create the SQL Server database and apply migrations")
    migrate.add_argument(
        "--wait-seconds", type=float, default=0, help="wait this long for the server to start"
    )

    verify = commands.add_parser("verify", help="check gold against the generator manifest and SQL Server")
    paths(verify)
    verify.add_argument("--sql", action="store_true", help="also compare SQL Server with gold")
    return parser


# ---------------------------------------------------------------------------- commands
def cmd_generate(args: argparse.Namespace) -> int:
    from restaurant_pipeline.generator import GeneratorConfig, generate

    config = GeneratorConfig(
        sites=args.sites,
        days=args.days,
        start_date=args.start_date,
        seed=args.seed,
        late_files=args.late_files,
    )
    result = generate(config, args.landing)
    print(
        f"wrote {result.files_written} files to {args.landing}: {result.pos_order_rows} POS rows, "
        f"{result.shift_rows} shift rows, business dates {config.business_dates[0]} to "
        f"{config.business_dates[-1]}"
    )
    return 0


def _business_dates(args: argparse.Namespace) -> list[date]:
    dates = set(args.business_date)
    if (args.start_date is None) != (args.end_date is None):
        raise SystemExit("rdp run: --start-date and --end-date go together")
    if args.start_date is not None:
        if args.end_date < args.start_date:
            raise SystemExit("rdp run: --end-date is before --start-date")
        days = (args.end_date - args.start_date).days
        dates.update(args.start_date + timedelta(days=i) for i in range(days + 1))
    return sorted(dates)


def _loader(spark: Any, enabled: bool) -> Any:
    if not enabled:
        return None
    from restaurant_pipeline.warehouse import SqlServerLoader

    return SqlServerLoader(spark, SqlServerSettings.from_env())


def cmd_run(args: argparse.Namespace) -> int:
    from restaurant_pipeline.pipeline import RunOptions, run, sql_changes, summary_markdown
    from restaurant_pipeline.quality import DataQualityError
    from restaurant_pipeline.spark import build_spark

    dates = _business_dates(args)
    if args.arrival_date and (dates or args.arrivals_through):
        raise SystemExit(
            "rdp run: --arrival-date cannot be combined with business dates or --arrivals-through"
        )
    if args.expect_no_changes and not args.load_sql:
        raise SystemExit("rdp run: --expect-no-changes needs --load-sql")

    spark = build_spark(with_jdbc=args.load_sql)
    try:
        options = RunOptions(
            business_dates=dates,
            arrival_date=args.arrival_date,
            arrivals_through=args.arrivals_through,
            max_reject_rate=args.max_reject_rate,
        )
        report = run(
            spark,
            LandingPaths(args.landing),
            LakePaths(args.lake),
            options,
            loader=_loader(spark, args.load_sql),
        )
    except DataQualityError as error:
        print(f"STOPPED: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()

    print(summary_markdown(report))
    if args.expect_no_changes:
        changes = sql_changes(report)
        if any(changes.values()):
            print(f"FAILED: expected no warehouse changes, got {changes}", file=sys.stderr)
            return 1
        print("OK: the re-run changed no warehouse rows (0 inserted, 0 updated, 0 deleted)")
    return 0


def cmd_replay(args: argparse.Namespace) -> int:
    from restaurant_pipeline.pipeline import replay, replay_markdown
    from restaurant_pipeline.quality import DataQualityError
    from restaurant_pipeline.spark import build_spark

    spark = build_spark(with_jdbc=args.load_sql)
    try:
        reports = replay(
            spark,
            LandingPaths(args.landing),
            LakePaths(args.lake),
            max_reject_rate=args.max_reject_rate,
            loader=_loader(spark, args.load_sql),
        )
    except DataQualityError as error:
        print(f"STOPPED: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    print(replay_markdown(reports))
    return 0


def cmd_migrate(args: argparse.Namespace) -> int:
    from restaurant_pipeline.warehouse import migrate, wait_for_server

    settings = SqlServerSettings.from_env()
    if args.wait_seconds > 0:
        wait_for_server(settings, args.wait_seconds)
    applied = migrate(settings)
    names = ", ".join(m.label for m in applied) or "none (already up to date)"
    print(f"database {settings.database}: applied {names}")
    return 0


def _ratio(numerator: Decimal | int | str, denominator: Decimal | int | str, scale: int = 1) -> str:
    if not Decimal(denominator):
        return "n/a"
    value = Decimal(numerator) * scale / Decimal(denominator)
    return str(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def verify_markdown(comparisons: Sequence[Any], inventory: dict[str, Any], sql_counts: dict[str, int]) -> str:
    lines = ["### Verification", "", "| check | rows compared | result |", "|---|---:|---|"]
    for c in comparisons:
        result = "match" if c.passed else f"{len(c.mismatches)} mismatches"
        lines.append(f"| {c.name} | {c.compared} | {result} |")
    totals = inventory["gold_totals"]
    dates = inventory["business_dates"]
    lines += [
        "",
        f"Business dates in gold: {dates['count']} ({dates['first']} to {dates['last']}).",
        "",
        "| table | rows |",
        "|---|---:|",
        *[f"| {name} | {count} |" for name, count in inventory["rows"].items()],
        *[f"| sql {name} | {count} |" for name, count in sql_counts.items()],
        "",
        "Rejects by entity and reason:",
        "",
        *[
            f"- {entity} {reason}: {count}"
            for entity, reasons in sorted(inventory["rejects"].items())
            for reason, count in sorted(reasons.items())
        ],
        "",
        "Gold totals over all dates and sites:",
        "",
        *[f"- {name}: {value}" for name, value in totals.items()],
        f"- labour cost %: {_ratio(totals['labour_cost'], totals['net_sales'], 100)}",
        f"- sales per labour hour: {_ratio(totals['net_sales'], totals['labour_hours'])}",
    ]
    return "\n".join(lines) + "\n"


def cmd_verify(args: argparse.Namespace) -> int:
    from restaurant_pipeline import reconcile
    from restaurant_pipeline.pipeline import append_step_summary
    from restaurant_pipeline.spark import build_spark

    landing, lake = LandingPaths(args.landing), LakePaths(args.lake)
    manifest = reconcile.load_manifest(landing.manifest)
    spark = build_spark()
    try:
        comparisons = [
            reconcile.silver_vs_manifest(spark, lake, manifest),
            reconcile.gold_vs_manifest(spark, lake, manifest),
        ]
        sql_counts: dict[str, int] = {}
        if args.sql:
            from restaurant_pipeline import warehouse

            settings = SqlServerSettings.from_env()
            comparisons += reconcile.sql_vs_gold(
                reconcile.gold_daily(spark, lake),
                reconcile.gold_labour_by_role(spark, lake),
                warehouse.daily_kpis(settings),
                warehouse.labour_by_role(settings),
            )
            sql_counts = warehouse.table_counts(settings)
        inventory = reconcile.lake_inventory(spark, lake)
    finally:
        spark.stop()

    markdown = verify_markdown(comparisons, inventory, sql_counts)
    print(markdown)
    for c in comparisons:
        for mismatch in c.mismatches[:20]:
            print(f"MISMATCH {c.name}: {mismatch}", file=sys.stderr)
    append_step_summary(markdown)
    lake.runs.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    (lake.runs / f"verify-{stamp}.json").write_text(
        json.dumps(
            {
                "comparisons": [c.as_dict() for c in comparisons],
                "inventory": inventory,
                "sql_table_counts": sql_counts,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    return 0 if all(c.passed for c in comparisons) else 1


COMMANDS = {
    "generate": cmd_generate,
    "run": cmd_run,
    "replay": cmd_replay,
    "migrate": cmd_migrate,
    "verify": cmd_verify,
}


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return COMMANDS[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
