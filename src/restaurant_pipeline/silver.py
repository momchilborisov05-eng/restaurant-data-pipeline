"""Silver layer: typed, validated, de-duplicated records and a rejects table.

Every transform here is a pure function from DataFrames to DataFrames, so it can be
tested on small in-memory inputs without touching the file system.

Rules applied to every feed:
- Records that cannot be parsed at all are rejected as MALFORMED_RECORD.
- Records are de-duplicated by business key: the newest ``updated_at`` wins, then the
  later arrival, then the source file name, then a content hash (fully deterministic).
- Only the winning version is validated. If the newest version is broken it is
  rejected; the pipeline never falls back to an older version silently.
- Each rejected record gets exactly one reason code (the first rule it breaks).
- A record belongs to the business date derived from its own timestamp. When that
  timestamp is unreadable, the reject is filed under the trading date in the file
  name, and failing that, under the arrival date.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from enum import StrEnum

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from pyspark.sql.window import WindowSpec

from restaurant_pipeline.config import BUSINESS_DAY_CUTOFF_HOUR, MAX_SHIFT_HOURS, TIMESTAMP_FORMAT
from restaurant_pipeline.schemas import CORRUPT_RECORD, ORDER_FIELDS, SHIFT_FIELDS

MONEY = DecimalType(10, 2)
AMOUNT = DecimalType(12, 2)
HOURS = DecimalType(8, 2)
RATE = DecimalType(8, 2)


class Reason(StrEnum):
    MALFORMED_RECORD = "MALFORMED_RECORD"
    MISSING_KEY = "MISSING_KEY"
    BAD_TIMESTAMP = "BAD_TIMESTAMP"
    UNKNOWN_SITE = "UNKNOWN_SITE"
    UNKNOWN_ROLE = "UNKNOWN_ROLE"
    INVALID_VALUE = "INVALID_VALUE"
    NON_POSITIVE_QUANTITY = "NON_POSITIVE_QUANTITY"
    NEGATIVE_AMOUNT = "NEGATIVE_AMOUNT"
    REFUND_WITHOUT_ORIGINAL = "REFUND_WITHOUT_ORIGINAL"
    MISSING_CLOCK_OUT = "MISSING_CLOCK_OUT"
    INVALID_SHIFT_INTERVAL = "INVALID_SHIFT_INTERVAL"
    SHIFT_TOO_LONG = "SHIFT_TOO_LONG"
    OVERLAPPING_SHIFT = "OVERLAPPING_SHIFT"


class Entity(StrEnum):
    ORDER = "order"
    ORDER_LINE = "order_line"
    SHIFT = "shift"


@dataclass(frozen=True)
class Rule:
    reason: Reason
    failed: Column  # true when the record breaks the rule
    detail: Column  # human-readable explanation stored with the reject


@dataclass(frozen=True)
class SilverOrders:
    orders: DataFrame
    lines: DataFrame
    rejects: DataFrame
    superseded: DataFrame  # older versions dropped by de-duplication


@dataclass(frozen=True)
class SilverShifts:
    shifts: DataFrame
    rejects: DataFrame
    superseded: DataFrame


# --------------------------------------------------------------------------- helpers
def blank_to_null(column: str | Column) -> Column:
    value = F.trim(F.col(column) if isinstance(column, str) else column)
    return F.when(value == "", F.lit(None).cast("string")).otherwise(value)


def parse_timestamp(column: str | Column) -> Column:
    """Strict ISO parse. Anything else, including impossible dates, becomes NULL."""
    return F.to_timestamp(F.col(column) if isinstance(column, str) else column, TIMESTAMP_FORMAT)


def business_date_of(timestamp: Column) -> Column:
    """Trading day of a timestamp: before the cut-off hour it still counts as the previous day."""
    return F.to_date(timestamp - F.expr(f"INTERVAL {BUSINESS_DAY_CUTOFF_HOUR} HOURS"))


def strict_int(column: Column) -> Column:
    """Whole number or NULL. Plain casting would silently turn '2.5' into 2."""
    as_decimal = column.cast(DecimalType(24, 6))
    return F.when(as_decimal == F.floor(as_decimal), as_decimal.cast("int"))


def attributed_date(business_date: Column) -> Column:
    """Date a record is filed under: its own business date, else the file's, else the arrival date."""
    return F.coalesce(business_date, F.col("_file_business_date"), F.col("arrival_date"))


def first_failure(rules: Sequence[Rule]) -> tuple[Column, Column]:
    """Reason code and detail of the first rule a record breaks, or NULLs if it passes."""
    reason: Column = F.lit(None).cast("string")
    detail: Column = F.lit(None).cast("string")
    for rule in reversed(rules):
        failed = F.coalesce(rule.failed, F.lit(False))
        reason = F.when(failed, F.lit(rule.reason.value)).otherwise(reason)
        detail = F.when(failed, rule.detail).otherwise(detail)
    return reason, detail


def _quoted(column: str) -> Column:
    return F.concat(F.lit("'"), F.coalesce(F.col(column), F.lit("")), F.lit("'"))


def _newest_first(key: str) -> WindowSpec:
    return Window.partitionBy(key).orderBy(
        F.col("updated_at_ts").desc_nulls_last(),
        F.col("arrival_date").desc(),
        F.col("_source_file").desc(),
        F.col("_record_hash").desc(),
    )


def _rejects(
    frame: DataFrame,
    entity: Entity,
    record_key: Column,
    reason: Column,
    detail: Column,
    raw_record: Column,
) -> DataFrame:
    return frame.select(
        F.col("attributed_date").alias("business_date"),
        F.lit(entity.value).alias("entity"),
        record_key.alias("record_key"),
        reason.alias("reason_code"),
        detail.alias("reason_detail"),
        F.col("_source_file").alias("source_file"),
        F.col("arrival_date"),
        raw_record.alias("raw_record"),
    )


def _known(reference: DataFrame, key: str, *columns: Column | str) -> DataFrame:
    """Reference rows for a lookup join, one per key so the join can never fan out."""
    return F.broadcast(reference.select(key, *columns).dropDuplicates([key]))


def _versions(
    bronze: DataFrame, fields: Sequence[str], extra: Sequence[str] = ()
) -> tuple[DataFrame, DataFrame]:
    """Split bronze into malformed rows and well-formed rows with cleaned strings."""
    with_raw = bronze.withColumn("_raw", F.to_json(F.struct(*fields, *extra)))
    cleaned = with_raw.select(
        *[blank_to_null(name).alias(name) for name in fields],
        *extra,
        CORRUPT_RECORD,
        "_raw",
        "_source_file",
        "_file_business_date",
        "_record_hash",
        "arrival_date",
    )
    malformed = cleaned.filter(F.col(CORRUPT_RECORD).isNotNull())
    wellformed = cleaned.filter(F.col(CORRUPT_RECORD).isNull()).drop(CORRUPT_RECORD)
    return malformed, wellformed


def _attribute(frame: DataFrame, timestamp: str) -> DataFrame:
    return frame.withColumn("business_date", business_date_of(F.col(timestamp))).withColumn(
        "attributed_date", attributed_date(F.col("business_date"))
    )


def order_attributed_date() -> Column:
    """Business date a raw POS order row is filed under (used to find dates to reprocess)."""
    return attributed_date(business_date_of(parse_timestamp(blank_to_null("opened_at"))))


def shift_attributed_date() -> Column:
    """Business date a raw shift row is filed under (used to find dates to reprocess)."""
    return attributed_date(business_date_of(parse_timestamp(blank_to_null("clock_in"))))


# ----------------------------------------------------------------------------- orders
def build_silver_orders(bronze: DataFrame, sites: DataFrame, business_date: date) -> SilverOrders:
    target = F.lit(business_date)
    malformed, wellformed = _versions(bronze, ORDER_FIELDS, extra=("lines",))
    malformed = malformed.withColumn("attributed_date", attributed_date(F.lit(None).cast("date")))

    parsed = _attribute(
        wellformed.withColumns(
            {
                "opened_at_ts": parse_timestamp("opened_at"),
                "closed_at_ts": parse_timestamp("closed_at"),
                "updated_at_ts": parse_timestamp("updated_at"),
                "covers_int": strict_int(F.col("covers")),
            }
        ),
        "opened_at_ts",
    )
    keyless = parsed.filter(F.col("order_id").isNull())
    ranked = parsed.filter(F.col("order_id").isNotNull()).withColumn(
        "_version", F.row_number().over(_newest_first("order_id"))
    )
    superseded = ranked.filter((F.col("_version") > 1) & (F.col("attributed_date") == target))
    latest = ranked.filter(F.col("_version") == 1).join(
        _known(sites, "site_id", F.lit(True).alias("_site_known")), "site_id", "left"
    )

    rules = [
        Rule(Reason.MISSING_KEY, F.col("site_id").isNull(), F.lit("site_id is empty")),
        Rule(
            Reason.BAD_TIMESTAMP,
            F.col("opened_at_ts").isNull(),
            F.concat(F.lit("opened_at "), _quoted("opened_at"), F.lit(" is not yyyy-MM-ddTHH:mm:ss")),
        ),
        Rule(
            Reason.INVALID_VALUE,
            ~F.coalesce(F.col("order_type").isin("sale", "refund"), F.lit(False)),
            F.concat(F.lit("order_type "), _quoted("order_type"), F.lit(" is not sale or refund")),
        ),
        Rule(
            Reason.INVALID_VALUE,
            ~F.coalesce(F.col("status").isin("closed", "voided"), F.lit(False)),
            F.concat(F.lit("status "), _quoted("status"), F.lit(" is not closed or voided")),
        ),
        Rule(
            Reason.INVALID_VALUE,
            F.col("covers_int").isNull() | (F.col("covers_int") < 0),
            F.concat(F.lit("covers "), _quoted("covers"), F.lit(" is not a whole number >= 0")),
        ),
        Rule(
            Reason.REFUND_WITHOUT_ORIGINAL,
            (F.col("order_type") == "refund") & F.col("refund_of_order_id").isNull(),
            F.lit("refund has no refund_of_order_id"),
        ),
        Rule(
            Reason.UNKNOWN_SITE,
            F.col("_site_known").isNull(),
            F.concat(F.lit("site_id "), _quoted("site_id"), F.lit(" is not in reference data")),
        ),
    ]
    reason, detail = first_failure(rules)
    judged = latest.withColumn("_reason", reason).withColumn("_detail", detail)
    for_date = judged.filter(F.col("attributed_date") == target)
    accepted = for_date.filter(F.col("_reason").isNull())

    orders = accepted.select(
        "business_date",
        "order_id",
        "site_id",
        "order_type",
        "status",
        "channel",
        F.col("covers_int").alias("covers"),
        F.col("opened_at_ts").alias("opened_at"),
        F.col("closed_at_ts").alias("closed_at"),
        F.col("updated_at_ts").alias("updated_at"),
        "refund_of_order_id",
        # size(NULL) is -1 in Spark's default (non-ANSI) mode, hence the explicit check.
        F.when(F.col("lines").isNull(), F.lit(0)).otherwise(F.size("lines")).alias("line_count"),
        F.col("_source_file").alias("source_file"),
        "arrival_date",
    )
    lines, line_rejects = _build_lines(accepted)

    order_rejects = (
        _rejects(
            malformed.filter(F.col("attributed_date") == target),
            Entity.ORDER,
            F.lit(None).cast("string"),
            F.lit(Reason.MALFORMED_RECORD.value),
            F.lit("record is not valid JSON"),
            F.col(CORRUPT_RECORD),
        )
        .unionByName(
            _rejects(
                keyless.filter(F.col("attributed_date") == target),
                Entity.ORDER,
                F.lit(None).cast("string"),
                F.lit(Reason.MISSING_KEY.value),
                F.lit("order_id is empty"),
                F.col("_raw"),
            )
        )
        .unionByName(
            _rejects(
                for_date.filter(F.col("_reason").isNotNull()),
                Entity.ORDER,
                F.col("order_id"),
                F.col("_reason"),
                F.col("_detail"),
                F.col("_raw"),
            )
        )
        .unionByName(line_rejects)
    )
    return SilverOrders(orders=orders, lines=lines, rejects=order_rejects, superseded=superseded)


def _build_lines(accepted_orders: DataFrame) -> tuple[DataFrame, DataFrame]:
    exploded = accepted_orders.select(
        "business_date",
        "attributed_date",
        "order_id",
        "site_id",
        "order_type",
        "status",
        "_source_file",
        "arrival_date",
        F.explode("lines").alias("line"),
    )
    line = F.col("line")
    discount_raw = blank_to_null(line["discount_amount"])
    parsed = exploded.withColumns(
        {
            "line_no_int": strict_int(blank_to_null(line["line_no"])),
            "quantity_int": strict_int(blank_to_null(line["quantity"])),
            "unit_price_dec": blank_to_null(line["unit_price"]).cast(MONEY),
            "discount_raw": discount_raw,
            "discount_dec": F.coalesce(discount_raw.cast(MONEY), F.lit(0).cast(MONEY)),
        }
    ).withColumn("gross_dec", (F.col("quantity_int") * F.col("unit_price_dec")).cast(AMOUNT))

    def raw_value(field: str) -> Column:
        return F.concat(F.lit("'"), F.coalesce(line[field], F.lit("")), F.lit("'"))

    rules = [
        Rule(Reason.MISSING_KEY, F.col("line_no_int").isNull(), F.lit("line_no is empty or not a number")),
        Rule(
            Reason.INVALID_VALUE,
            F.col("quantity_int").isNull(),
            F.concat(F.lit("quantity "), raw_value("quantity"), F.lit(" is not a whole number")),
        ),
        Rule(
            Reason.NON_POSITIVE_QUANTITY,
            F.col("quantity_int") <= 0,
            F.concat(F.lit("quantity is "), F.col("quantity_int").cast("string")),
        ),
        Rule(
            Reason.INVALID_VALUE,
            F.col("unit_price_dec").isNull(),
            F.concat(F.lit("unit_price "), raw_value("unit_price"), F.lit(" is not a number")),
        ),
        Rule(
            Reason.NEGATIVE_AMOUNT,
            F.col("unit_price_dec") < 0,
            F.concat(F.lit("unit_price is "), F.col("unit_price_dec").cast("string")),
        ),
        Rule(
            Reason.INVALID_VALUE,
            F.col("discount_raw").isNotNull() & F.col("discount_raw").cast(MONEY).isNull(),
            F.concat(F.lit("discount_amount "), raw_value("discount_amount"), F.lit(" is not a number")),
        ),
        Rule(
            Reason.NEGATIVE_AMOUNT,
            F.col("discount_dec") < 0,
            F.concat(F.lit("discount_amount is "), F.col("discount_dec").cast("string")),
        ),
        Rule(
            Reason.INVALID_VALUE,
            F.col("discount_dec") > F.col("gross_dec"),
            F.lit("discount_amount is larger than quantity x unit_price"),
        ),
    ]
    reason, detail = first_failure(rules)
    judged = parsed.withColumn("_reason", reason).withColumn("_detail", detail)

    lines = judged.filter(F.col("_reason").isNull()).select(
        "business_date",
        "order_id",
        F.col("line_no_int").alias("line_no"),
        "site_id",
        "order_type",
        "status",
        F.col("line")["item_id"].alias("item_id"),
        F.col("line")["item_name"].alias("item_name"),
        F.col("line")["category"].alias("category"),
        F.col("quantity_int").alias("quantity"),
        F.col("unit_price_dec").alias("unit_price"),
        F.col("discount_dec").alias("discount_amount"),
        F.col("gross_dec").alias("gross_amount"),
        (F.col("gross_dec") - F.col("discount_dec")).cast(AMOUNT).alias("net_amount"),
    )
    rejects = _rejects(
        judged.filter(F.col("_reason").isNotNull()),
        Entity.ORDER_LINE,
        F.concat_ws("#", F.col("order_id"), F.coalesce(line["line_no"], F.lit("?"))),
        F.col("_reason"),
        F.col("_detail"),
        F.to_json(F.struct(F.col("order_id"), F.col("line"))),
    )
    return lines, rejects


# ----------------------------------------------------------------------------- shifts
def build_silver_shifts(
    bronze: DataFrame, sites: DataFrame, roles: DataFrame, business_date: date
) -> SilverShifts:
    target = F.lit(business_date)
    malformed, wellformed = _versions(bronze, SHIFT_FIELDS)
    malformed = malformed.withColumn("attributed_date", attributed_date(F.lit(None).cast("date")))

    parsed = _attribute(
        wellformed.withColumns(
            {
                "clock_in_ts": parse_timestamp("clock_in"),
                "clock_out_ts": parse_timestamp("clock_out"),
                "updated_at_ts": parse_timestamp("updated_at"),
                "break_int": strict_int(F.coalesce(F.col("break_minutes"), F.lit("0"))),
                "rate_dec": F.col("hourly_rate").cast(RATE),
            }
        ),
        "clock_in_ts",
    )
    keyless = parsed.filter(F.col("shift_id").isNull())
    ranked = parsed.filter(F.col("shift_id").isNotNull()).withColumn(
        "_version", F.row_number().over(_newest_first("shift_id"))
    )
    superseded = ranked.filter((F.col("_version") > 1) & (F.col("attributed_date") == target))
    latest = (
        ranked.filter(F.col("_version") == 1)
        .join(_known(sites, "site_id", F.lit(True).alias("_site_known")), "site_id", "left")
        .join(_known(roles, "role_code", "default_hourly_rate"), "role_code", "left")
    )
    duration_seconds = F.unix_timestamp("clock_out_ts") - F.unix_timestamp("clock_in_ts")

    rules = [
        Rule(
            Reason.MISSING_KEY,
            F.col("site_id").isNull() | F.col("employee_id").isNull() | F.col("role_code").isNull(),
            F.lit("site_id, employee_id or role_code is empty"),
        ),
        Rule(
            Reason.BAD_TIMESTAMP,
            F.col("clock_in_ts").isNull(),
            F.concat(F.lit("clock_in "), _quoted("clock_in"), F.lit(" is not yyyy-MM-ddTHH:mm:ss")),
        ),
        Rule(Reason.MISSING_CLOCK_OUT, F.col("clock_out").isNull(), F.lit("shift has no clock_out")),
        Rule(
            Reason.BAD_TIMESTAMP,
            F.col("clock_out_ts").isNull(),
            F.concat(F.lit("clock_out "), _quoted("clock_out"), F.lit(" is not yyyy-MM-ddTHH:mm:ss")),
        ),
        Rule(
            Reason.INVALID_SHIFT_INTERVAL,
            F.col("clock_out_ts") <= F.col("clock_in_ts"),
            F.lit("clock_out is not after clock_in"),
        ),
        Rule(
            Reason.SHIFT_TOO_LONG,
            duration_seconds > MAX_SHIFT_HOURS * 3600,
            F.concat(
                F.lit("shift lasts "),
                F.round(duration_seconds / 3600, 1).cast("string"),
                F.lit(f" hours, more than {MAX_SHIFT_HOURS}"),
            ),
        ),
        Rule(
            Reason.UNKNOWN_SITE,
            F.col("_site_known").isNull(),
            F.concat(F.lit("site_id "), _quoted("site_id"), F.lit(" is not in reference data")),
        ),
        Rule(
            Reason.UNKNOWN_ROLE,
            F.col("default_hourly_rate").isNull(),
            F.concat(F.lit("role_code "), _quoted("role_code"), F.lit(" is not in reference data")),
        ),
        Rule(
            Reason.INVALID_VALUE,
            F.col("break_int").isNull() | (F.col("break_int") < 0),
            F.concat(F.lit("break_minutes "), _quoted("break_minutes"), F.lit(" is not a whole number >= 0")),
        ),
        Rule(
            Reason.INVALID_VALUE,
            F.col("hourly_rate").isNotNull() & (F.col("rate_dec").isNull() | (F.col("rate_dec") <= 0)),
            F.concat(F.lit("hourly_rate "), _quoted("hourly_rate"), F.lit(" is not a positive number")),
        ),
    ]
    reason, detail = first_failure(rules)
    judged = latest.withColumn("_reason", reason).withColumn("_detail", detail)
    for_date = judged.filter(F.col("attributed_date") == target)

    # Overlaps: an employee's time is counted once. Minutes that overlap an earlier
    # shift of the same employee (at any site, on any date) are trimmed from the later
    # shift; a shift entirely inside an earlier one is rejected. The window runs over
    # every valid shift so a shift that crosses midnight is seen by the next day too.
    earlier = (
        Window.partitionBy("employee_id")
        .orderBy("clock_in_ts", "shift_id")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    trimmed = (
        judged.filter(F.col("_reason").isNull())
        .withColumn("_prev_end", F.max("clock_out_ts").over(earlier))
        .withColumn(
            "_effective_start",
            F.greatest(F.col("clock_in_ts"), F.coalesce(F.col("_prev_end"), F.col("clock_in_ts"))),
        )
        .filter(F.col("attributed_date") == target)
    )
    covered = F.col("_effective_start") >= F.col("clock_out_ts")
    paid_seconds = F.greatest(
        F.lit(0).cast("long"),
        F.unix_timestamp("clock_out_ts") - F.unix_timestamp("_effective_start") - F.col("break_int") * 60,
    )
    rate = F.coalesce(F.col("rate_dec"), F.col("default_hourly_rate"))
    paid_hours = F.round(F.col("paid_seconds").cast(DecimalType(12, 0)) / F.lit(3600), 2).cast(HOURS)

    shifts = (
        trimmed.filter(~covered)
        .withColumn("paid_seconds", paid_seconds)
        .withColumn("paid_hours", paid_hours)
        .select(
            "business_date",
            "shift_id",
            "site_id",
            "employee_id",
            "role_code",
            F.col("clock_in_ts").alias("clock_in"),
            F.col("clock_out_ts").alias("clock_out"),
            F.col("break_int").alias("break_minutes"),
            rate.cast(RATE).alias("hourly_rate"),
            F.when(F.col("rate_dec").isNotNull(), F.lit("shift"))
            .otherwise(F.lit("role_default"))
            .alias("rate_source"),
            (F.unix_timestamp("_effective_start") - F.unix_timestamp("clock_in_ts")).alias(
                "overlap_seconds_trimmed"
            ),
            "paid_seconds",
            "paid_hours",
            F.round(F.col("paid_hours") * rate, 2).cast(AMOUNT).alias("labour_cost"),
            F.col("_source_file").alias("source_file"),
            "arrival_date",
        )
    )

    shift_rejects = (
        _rejects(
            malformed.filter(F.col("attributed_date") == target),
            Entity.SHIFT,
            F.lit(None).cast("string"),
            F.lit(Reason.MALFORMED_RECORD.value),
            F.lit("row does not match the CSV header"),
            F.col(CORRUPT_RECORD),
        )
        .unionByName(
            _rejects(
                keyless.filter(F.col("attributed_date") == target),
                Entity.SHIFT,
                F.lit(None).cast("string"),
                F.lit(Reason.MISSING_KEY.value),
                F.lit("shift_id is empty"),
                F.col("_raw"),
            )
        )
        .unionByName(
            _rejects(
                for_date.filter(F.col("_reason").isNotNull()),
                Entity.SHIFT,
                F.col("shift_id"),
                F.col("_reason"),
                F.col("_detail"),
                F.col("_raw"),
            )
        )
        .unionByName(
            _rejects(
                trimmed.filter(covered),
                Entity.SHIFT,
                F.col("shift_id"),
                F.lit(Reason.OVERLAPPING_SHIFT.value),
                F.concat(F.lit("shift is fully inside an earlier shift of employee "), F.col("employee_id")),
                F.col("_raw"),
            )
        )
    )
    return SilverShifts(shifts=shifts, rejects=shift_rejects, superseded=superseded)


# -------------------------------------------------------------------------- reference
def build_silver_sites(raw: DataFrame) -> DataFrame:
    return raw.select(
        blank_to_null("site_id").alias("site_id"),
        blank_to_null("site_name").alias("site_name"),
        blank_to_null("city").alias("city"),
        blank_to_null("region").alias("region"),
        strict_int(F.col("seats")).alias("seats"),
        F.to_date(blank_to_null("opened_on"), "yyyy-MM-dd").alias("opened_on"),
    )


def build_silver_roles(raw: DataFrame) -> DataFrame:
    return raw.select(
        blank_to_null("role_code").alias("role_code"),
        blank_to_null("role_name").alias("role_name"),
        blank_to_null("department").alias("department"),
        blank_to_null("default_hourly_rate").cast(RATE).alias("default_hourly_rate"),
    )
