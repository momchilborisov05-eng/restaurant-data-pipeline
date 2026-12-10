# restaurant-data-pipeline

[![CI](https://github.com/momchilborisov05-eng/restaurant-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/momchilborisov05-eng/restaurant-data-pipeline/actions/workflows/ci.yml)

A PySpark batch pipeline for restaurant point-of-sale (POS) sales and staff shifts. It turns
raw daily exports from each restaurant site into daily KPIs per site, checks the data on the
way, and loads the results into SQL Server through a staging schema and a T-SQL `MERGE`
stored procedure.

The layers follow the bronze, silver and gold (medallion) pattern used in Fabric lakehouses.
Here they are plain Parquet folders on local disk, processed with PySpark 3.5.

The data is synthetic. A seeded generator writes the export files, dirt included, and a
manifest of what the pipeline should produce. Tests and CI hold the pipeline to that manifest.

## Architecture

```mermaid
flowchart LR
    gen["rdp generate<br/>seeded synthetic exports"] --> landing

    subgraph landing["data/landing"]
        pos["pos_orders/arrival_date=YYYY-MM-DD/*.jsonl"]
        shifts["shifts/arrival_date=YYYY-MM-DD/*.csv"]
        ref["reference/ sites and roles"]
    end

    landing --> bronze["bronze<br/>raw strings + ingestion metadata<br/>partitioned by arrival_date"]
    bronze --> silver["silver<br/>typed, deduplicated (latest wins)<br/>orders, order_lines, shifts"]
    bronze --> rejects["silver.rejects<br/>one reason code per bad row"]
    silver --> dq{"data quality checks<br/>hard errors stop the run"}
    dq -->|pass| gold["gold star schema<br/>partition overwrite per business date"]
    gold -->|Spark JDBC| stg["SQL Server stg.*"]
    stg -->|EXEC dw.usp_merge_daily_facts| dw["SQL Server dw.*<br/>facts, dimensions, views"]
    gold --> verify["rdp verify<br/>gold vs manifest, SQL vs gold"]
    dw --> verify
```

One run of `rdp run` does this for each business date it touches:

1. **Bronze.** Reads the landing files with an all-string schema, so nothing is lost on read.
   Malformed JSON lines and CSV rows with the wrong number of fields are kept and flagged.
   Each row gets its source file, the business date in the file name, the arrival date, the
   load time and a hash of the record.
2. **Silver.** Casts to typed columns and attributes each record to a business day (a trading
   day ends at 05:00, so a 01:30 order belongs to the previous day). Keeps the latest version
   of each order and shift (by `updated_at`, then arrival date, then file name). Rows that
   break a rule go to `silver/rejects` with one reason code each. Overlapping shifts of the
   same employee are trimmed, or rejected if fully covered by an earlier shift.
3. **Checks.** Reject rate per entity, unique keys, not-null columns, orphan lines, and
   reconciliation of gold totals with silver totals. Any failed error check raises
   `DataQualityError` before silver or gold is written, so a bad day never replaces a good one.
4. **Gold.** Builds the fact rows for the date and overwrites only that date's partition.
   Running the same date twice gives the same rows.
5. **SQL Server (optional, `--load-sql`).** Stages the date's gold rows with Spark JDBC, then
   runs `EXEC dw.usp_merge_daily_facts @business_date`. The procedure merges only that date:
   it inserts new rows, updates changed rows, deletes rows that gold no longer has, and
   returns the counts. A run that changes nothing reports 0 / 0 / 0.

`rdp replay` runs the pipeline once per landing folder in arrival order, the way a daily
schedule would see the files, including late files and re-sent corrections.

## Data model

Gold (Parquet) and SQL Server (`dw` schema) hold the same star schema. SQL Server adds
surrogate keys for sites and roles; the lake keeps natural keys.

```mermaid
erDiagram
    dim_date ||--o{ fact_daily_site_kpis : date_key
    dim_site ||--o{ fact_daily_site_kpis : site
    dim_date ||--o{ fact_labour_by_role : date_key
    dim_site ||--o{ fact_labour_by_role : site
    dim_role ||--o{ fact_labour_by_role : role

    dim_date {
        int date_key PK "yyyymmdd"
        date calendar_date
        tinyint day_of_week "ISO, 1 = Monday"
        tinyint iso_week
        bit is_weekend
    }
    dim_site {
        int site_key PK "SQL Server only"
        varchar site_id UK
        varchar site_name
        varchar city
        varchar region
        smallint seats
    }
    dim_role {
        int role_key PK "SQL Server only"
        varchar role_code UK
        varchar role_name
        varchar department
        decimal default_hourly_rate
    }
    fact_daily_site_kpis {
        int date_key PK
        int site_key PK
        int order_count
        int covers
        decimal gross_sales
        decimal discount_amount
        decimal refund_amount
        decimal net_sales
        int void_count
        decimal void_amount
        int shift_count
        decimal labour_hours
        decimal labour_cost
        decimal labour_cost_pct
        decimal sales_per_labour_hour
    }
    fact_labour_by_role {
        int date_key PK
        int site_key PK
        int role_key PK
        int shift_count
        int employee_count
        decimal labour_hours
        decimal labour_cost
        decimal avg_hourly_rate
    }
```

Silver tables: `orders`, `order_lines`, `shifts` and `rejects`, all partitioned by
`business_date`. A reject row keeps the entity, record key, reason code, a readable detail
(for example `quantity is -2`), the source file, the arrival date and the raw record.

### T-SQL objects

Applied in order by `rdp migrate`, which records each script and its checksum in
`dbo.schema_migrations` and refuses to run if an applied script was edited or removed.

| script | creates |
|---|---|
| `V001__create_schemas.sql` | schemas `dw` and `stg` |
| `V002__create_dimensions.sql` | `dw.dim_date`, `dw.dim_site`, `dw.dim_role` |
| `V003__create_facts.sql` | `dw.fact_daily_site_kpis`, `dw.fact_labour_by_role`, `dw.load_log` |
| `V004__create_staging.sql` | `stg.*` tables, one per gold table |
| `V005__create_merge_procedures.sql` | `dw.usp_merge_dimensions`, `dw.usp_merge_daily_facts` |
| `V006__create_reporting_views.sql` | `dw.vw_site_daily_kpis`, `dw.vw_site_weekly_kpis` |

`dw.usp_merge_daily_facts` refuses to run (`THROW`) when the date is not in `dim_date`, when
staging holds rows of another date, or when staging references a site or role that is not in
the dimensions. Every merge writes its counts to `dw.load_log`.

## KPI definitions

Money is GBP. All values are per site and business date.

| KPI | definition |
|---|---|
| Gross sales | quantity x unit price over closed sale orders |
| Net sales | gross sales - discounts - refunds. Voided orders count nowhere in sales |
| Covers | guests on closed sale orders |
| Labour hours | clock-out - clock-in - unpaid break, after trimming overlapping shifts |
| Labour cost | paid hours x hourly rate (the shift's rate, else the role's default rate) |
| Labour cost % | labour cost / net sales x 100, rounded to 2 places. NULL when net sales is 0 or less |
| SPLH | sales per labour hour: net sales / labour hours. NULL when there are no hours |

## Reject reason codes

| code | when |
|---|---|
| `MALFORMED_RECORD` | the line could not be parsed (broken JSON, wrong number of CSV fields) |
| `MISSING_KEY` | an empty order id, site, line number, shift id, employee or role |
| `BAD_TIMESTAMP` | a timestamp that does not parse, such as 2026-11-31 |
| `INVALID_VALUE` | a value outside its domain (order type, status, covers, quantity, price, discount, break, rate) |
| `NON_POSITIVE_QUANTITY` | an order line with quantity 0 or less |
| `NEGATIVE_AMOUNT` | a negative price or discount |
| `REFUND_WITHOUT_ORIGINAL` | a refund with no `refund_of_order_id` |
| `UNKNOWN_SITE`, `UNKNOWN_ROLE` | not in the reference files |
| `MISSING_CLOCK_OUT` | a shift that was never clocked out |
| `INVALID_SHIFT_INTERVAL` | clock-out at or before clock-in |
| `SHIFT_TOO_LONG` | a shift longer than 16 hours |
| `OVERLAPPING_SHIFT` | a shift fully covered by an earlier shift of the same employee |

## How to run

Needs Python 3.11 or newer and Java 17 (for Spark).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

rdp generate                       # 6 sites, 14 days, seed 42 -> data/landing
rdp run                            # every business date in the landing files
rdp run --business-date 2026-11-05 # one date
rdp replay                         # one run per arrival folder, like a daily schedule
rdp verify                         # silver and gold against the generator manifest
```

With SQL Server (any 2019 or 2022 instance; CI uses the `mssql/server:2022-latest` image):

```bash
export MSSQL_HOST=localhost MSSQL_PORT=1433 MSSQL_USER=sa MSSQL_PASSWORD=<your password>
rdp migrate --wait-seconds 60      # creates restaurant_dw and applies sql/migrations
rdp replay --load-sql
rdp verify --sql                   # SQL Server rows and totals against gold
rdp run --load-sql --expect-no-changes
```

Tests:

```bash
ruff check . && ruff format --check . && mypy
pytest -m "not integration"        # needs Java; Spark runs locally
pytest -m integration              # needs the MSSQL_* variables above
```

Each run writes a JSON report to `data/lake/_runs/` with row counts, rejects by reason,
check results, timings and the SQL merge counts.

## Results from CI

Every push runs three jobs on GitHub-hosted Ubuntu runners. The numbers in this section come
from [CI run 48511642624](https://github.com/momchilborisov05-eng/restaurant-data-pipeline/actions/runs/48511642624).
Its run reports are attached to it as the `run-reports` artifact. The data is seeded, so
every run gives the same row counts and totals; only the timings change.

| job | what it runs | result |
|---|---|---|
| Lint and type check | `ruff check`, `ruff format --check`, `mypy` (strict) | passed |
| Unit and pipeline tests | pytest on a local Spark session, including full runs of generator, bronze, silver and gold | 52 passed |
| Integration (SQL Server 2022) | SQL Server 2022 in Docker: `rdp migrate` twice, `rdp replay --load-sql`, `rdp verify --sql`, a re-run of every date with `--expect-no-changes`, `rdp verify --sql` again, then pytest | 7 passed |

The integration job uses the default dataset: 6 sites, 14 business dates (2 to 15 November
2026), seed 42.

**Rows in and out**

| stage | rows |
|---|---|
| landing | 139 POS files and 83 shift files in 15 arrival folders (one shift file is missing on purpose) |
| bronze | 6,350 order records and 1,007 shift records |
| silver, accepted | 6,150 orders, 21,454 order lines, 938 shifts |
| silver, older versions dropped by dedupe | 96 orders and 26 shifts |
| silver, rejected | 185 (table below) |
| gold | 84 rows in `fact_daily_site_kpis` (6 sites x 14 days), 525 in `fact_labour_by_role` |
| SQL Server | the same 84 and 525 rows, plus 1,095 dates, 6 sites and 7 roles |

Every bronze record ends up in exactly one place: 6,350 order records = 6,150 accepted + 104
rejected + 96 older versions, and 1,007 shift records = 938 + 43 + 26. Nine accepted shifts
were trimmed because they overlapped an earlier shift of the same employee.

**Rejects by reason.** All 185 match the generator manifest, per date, entity and reason
(137 groups compared).

| entity | reason | rows |
|---|---|---|
| order | `MISSING_KEY` | 35 |
| order | `BAD_TIMESTAMP` | 24 |
| order | `MALFORMED_RECORD` | 23 |
| order | `UNKNOWN_SITE` | 15 |
| order | `REFUND_WITHOUT_ORIGINAL` | 7 |
| order_line | `NON_POSITIVE_QUANTITY` | 38 |
| shift | `OVERLAPPING_SHIFT` | 13 |
| shift | `SHIFT_TOO_LONG` | 9 |
| shift | `MISSING_CLOCK_OUT` | 8 |
| shift | `BAD_TIMESTAMP` | 5 |
| shift | `INVALID_SHIFT_INTERVAL` | 4 |
| shift | `UNKNOWN_ROLE` | 4 |

The highest daily reject rate was 9.09% (5 of 55 shifts on 2026-11-09), under the 10% limit.

**Gold totals** over the 14 days: net sales 280,017.92 GBP from 5,917 orders and 13,296
covers; 6,338.52 labour hours costing 92,423.93 GBP. These match the generator manifest for
every site and date (84 rows compared).

**SQL Server.** The replay of 15 arrival folders inserted 1,717 rows (1,108 dimension rows
and 609 fact rows) and updated 33. The updates are earlier dates that changed when re-sent
corrections (one day after the main file) and late files (two days after) arrived. Nothing
was deleted. Re-running all 14 dates afterwards inserted 0, updated 0 and deleted 0 rows.
`rdp verify --sql` then compared SQL Server with gold column by column: 84 daily rows and 525
role rows, no differences.

**Timings** (Spark `local[2]` on a GitHub runner): each replay step took between 12.6 and 33.6
seconds (358 seconds for all 15); re-running all 14 dates took 185 seconds.

## Scope and limits

This is a portfolio project, built to show the moving parts of a batch pipeline end to end.
Please read it with these limits in mind.

- **Synthetic data, small volume.** The default dataset is 6 sites over 14 days: 6,150
  orders and 938 shifts in the CI run above. Spark runs in local mode on one machine.
  Nothing here was tuned or measured at production scale.
- **Local Parquet, not Delta Lake.** Partition overwrite per business date gives idempotent
  re-runs, but there are no ACID transactions, time travel or schema evolution.
- **No scheduler.** `rdp replay` imitates a daily schedule by processing arrival folders in
  order. There is no Airflow, Azure Data Factory or Fabric pipeline in this repository.
- **Late shift files.** Overlap trimming looks at the shifts known when a date is processed.
  If a shift file for an earlier day arrives late, the next day's trimming only catches up
  when that next day is run again. The generator sends late files only for POS orders (shift
  files come on time or not at all), so the tests do not cover this case.
- **Reject-rate limit per day.** The default limit is 10% per entity per business date. On a
  small site-day the rate moves in big steps (one bad shift out of 20 is 5%), so the limit
  is a run option (`--max-reject-rate`), not a constant.
- **SQL Server load is a full day replace, not CDC.** Each business date is staged in full and
  merged; there is no change data capture from source systems.
