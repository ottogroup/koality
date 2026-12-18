# Getting Started

This guide will help you get started with Koality for data quality monitoring.

## Installation

### Using pip

```bash
pip install koality
```

### Using uv

```bash
uv add koality
```

### Verifying a release

Releases from 2.0.0 on come with attestations that their wheel and sdist were built from
[ottogroup/koality](https://github.com/ottogroup/koality) by its `Release` workflow (`.github/workflows/release.yml`).
A file's details on PyPI (Download files → view details) show its provenance; to verify a file's
[PEP 740](https://peps.python.org/pep-0740/) attestation on PyPI, pass its name after `pypi:` (or a downloaded file's
path) to [pypi-attestations](https://github.com/pypi/pypi-attestations):

```bash
uvx pypi-attestations verify pypi --repository https://github.com/ottogroup/koality \
    pypi:koality-<version>-py3-none-any.whl
```

The same files have a build-provenance attestation on GitHub, which the [GitHub CLI](https://cli.github.com/) verifies
for a downloaded file:

```bash
pip download koality==<version> --no-deps --only-binary=:all: --python-version 3.12 -d dist
gh attestation verify dist/koality-<version>-py3-none-any.whl --repo ottogroup/koality \
    --signer-workflow ottogroup/koality/.github/workflows/release.yml
```

## Supported Databases

koality runs its checks in DuckDB and reads from what DuckDB attaches: DuckDB files, PostgreSQL, BigQuery, files on
S3 and Iceberg tables, among others. [Databases](databases/index.md) lists what's tested and how to connect.

## Basic Usage

### 1. Create a Configuration File

`koality init` writes a starting point: `koality init --template` a commented example, and `koality init --table` a
configuration proposed from a table's data. It profiles the table (with a date column, the rows of its latest date,
not one far ahead such as `9999-12-31`; `--date_column` names it, `--no_date_column` profiles all rows), proposes a
`CountCheck`, a `RelCountChangeCheck`, a `NullRatioCheck` per column, a `ValueSetCheck` per text column with few values
and a `DuplicateCheck` per unique key-like column, runs them on that data and sets each threshold around its result,
so the configuration passes `koality validate --connect` and `koality run` on it. A check whose thresholds couldn't
fail isn't proposed, but named in the file's header (e.g. a `NullRatioCheck` of a column that's always NULL), and a
latest day with far fewer rows than the days before gets a warning: it may be incomplete. Review the checks and
thresholds, and set the date filter's value to e.g. `yesterday` for daily runs:

```bash
koality init --table orders --database_setup "ATTACH 'shop.duckdb' AS shop (READ_ONLY)" \
    --database_accessor shop --output checks.yaml
```

Several tables go into one configuration, a bundle each (named as the table, or with its schema, e.g. `sales_orders`, if
two tables share a name), each with its own date filter in its defaults, on its own latest date (set them to one day,
e.g. `yesterday`, for `koality run --from/--to`; `-o check_bundles.<bundle>.filters.partition_date=...` sets one), or
none. Repeat `--table`, or give `--tables` a glob pattern of the database's `schema.table` names (unquoted, in any case;
tables, not views), e.g. all tables of a schema, and `--exclude` the ones to leave out. A table named twice is profiled
once, also written with or without the `--database_accessor` or the database's default schema (`main`, Postgres'
`public`, SQL Server's `dbo`; without `--database_accessor` DuckDB's current one), the schema in any case. A table that
can't be profiled (e.g. one without rows) is left out and named in the file's header, and doesn't stop the others.
`--tables` lists the tables of the database (the `--database_accessor`'s, DuckDB's own without) in DuckDB's catalog,
those of BigQuery, Snowflake and Redshift in the source's own
([#761](https://github.com/ottogroup/koality/issues/761)):

- **BigQuery** lists a dataset's tables (`INFORMATION_SCHEMA.TABLES`), so a pattern names its dataset, in its case:
  `--tables "sales.*"`, or of another project `--tables "my-project.sales.*"`; repeat `--tables` for several datasets.
  One without (`*`, `*.orders`, `sales_*.orders`) is an error. Listed are standard tables and clones, not external
  tables or snapshots. Each day of a date-sharded table (`events_20240110`) is a table: leave them out with
  `--exclude "sales.events_*"`.
- **Snowflake** lists the tables the secret's role may see in its database (`INFORMATION_SCHEMA.TABLES`), not external
  or temporary ones. With many tables, name the schema (`"sales.*"`): Snowflake refuses a query of its
  `INFORMATION_SCHEMA` that returns too much. Not tested against Snowflake.
- **Redshift** lists the tables the user may see in the handle's `DATABASE` (`SVV_REDSHIFT_TABLES`), not external ones
  (Redshift Spectrum's). A name with upper-case letters needs `enable_case_sensitive_identifier` on for koality's user.
  Not tested against Redshift.

For these three, a pattern (also `--exclude`'s) matches a table as it's listed: with its project only if the pattern
that listed it has one, and never with the database in Snowflake and Redshift; and a table named once with its project,
database or default schema and once without is two.

Name a table `--tables` doesn't list, e.g. a view or an external table, with `--table`.

```bash
koality init --table orders --table customers --database_setup "ATTACH 'shop.duckdb' AS shop (READ_ONLY)" \
    --database_accessor shop --output checks.yaml

koality init --tables "sales.*" --exclude "sales.tmp_*" --database_setup "ATTACH 'shop.duckdb' AS shop (READ_ONLY)" \
    --database_accessor shop --output checks.yaml
```

For a source behind an extension, pass it with `--extension` (e.g. `--extension bigquery:community`); it's installed
and loaded first, and the generated configuration declares it.

Or write one by hand:

Create a YAML configuration file (`checks.yaml`) that defines your data quality checks:

```yaml
name: my_dqm_checks
database_setup: |
  ATTACH 'my_database.duckdb' AS my_db;
database_accessor: my_db

defaults:
  result_table: dqm_results
  filters:
    partition_date:
      column: date
      value: "2024-01-01"
      type: date

check_bundles:
  - name: orders_checks
    defaults:
      table: orders
    checks:
      - check_type: NullRatioCheck
        check_column: order_id
        lower_threshold: 0.0
        upper_threshold: 0.0

      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1000
        upper_threshold: 1000000
        tags: [nightly]
```

#### Understanding database_setup and database_accessor

- **`extensions`**: DuckDB extensions to install (if missing) and load before `database_setup` runs, e.g. `bigquery` from the `community` repository. See [DuckDB extensions](configuration.md#duckdb-extensions).
- **`database_setup`**: SQL commands executed when the CheckExecutor initializes. Use this to attach databases, create secrets, and configure connections.
  A relative path in it (`ATTACH 'my_database.duckdb'`) is relative to the directory koality runs in, not to the
  configuration's file: run from another directory, DuckDB creates a new, empty database there (koality warns of it on
  that run).
  Attach a database you only read with `(READ_ONLY)`, as `koality init`'s example does: a missing file is then an
  error. The example above attaches `my_db` writable, as its `result_table` is written there.
- **`database_accessor`**: The alias/name of your attached database. Koality uses this to identify the database type and route queries appropriately.

**Example for Google Cloud BigQuery:**

```yaml
name: bigquery_checks
extensions:
  - name: bigquery
    repository: community
database_setup: |
  ATTACH 'project=my-gcp-project' AS bq (TYPE bigquery, READ_ONLY);
database_accessor: bq
```

When using BigQuery, Koality automatically uses the BigQuery Jobs API for reads (which supports views) and `bigquery_execute()` for writes.

### 2. Run Checks Programmatically

```python
from pathlib import Path

from koality import CheckExecutor
from koality.models import Config

# Load configuration (as `koality run` reads it, e.g. an unquoted NO stays text)
config = Config.from_yaml(Path("checks.yaml").read_text())

# Create executor and run checks; the with block closes the connection the executor opened (with what its
# database_setup attached), executor.close() does too
with CheckExecutor(config) as executor:
    results = executor.run()

# Handle results
if executor.check_failed:
    print("Some checks failed:")
    print(executor.get_failed_checks_msg())
elif executor.check_warned:
    print("Some checks warned:")
    print(executor.get_failed_checks_msg())
else:
    print("All checks passed!")
```

A run shows a progress bar of its checks on stderr only if stderr is a terminal, not in a CI or scheduler log (nor
in a notebook); `CheckExecutor(config, progress=False)` (`koality run --no-progress`) turns it off there too,
`progress=True` (`--progress`) shows it anyway.

#### Errors

A check that fails or errors is a result (its `RESULT` is `FAIL` or `ERROR`, see `executor.check_failed` and
`executor.check_errored`), not an exception. What stops a run is a
[`KoalityError`](machinery/exceptions.md), so `except KoalityError` catches each of these. `ConfigSyntaxError`,
`ConfigValidationError` and `DatabaseSetupError`, which replace another library's error, are also of that error's own type (e.g. `duckdb.IOException`, or PyYAML's
`ScannerError` with its `problem_mark`), with its message, and has it as its `__cause__`:

| Raised by | Exception | Also a |
|---|---|---|
| `Config.from_yaml`: text that isn't YAML | `ConfigSyntaxError` | PyYAML's error, `ValueError` |
| `Config.from_yaml`: a configuration that doesn't validate | `ConfigValidationError` | `pydantic.ValidationError`, `ValueError` |
| `Config.from_yaml`, `include_bundles`: an `include` matching no file or one outside the configuration's directory, an included file that isn't YAML | `ConfigError` | `ValueError` |
| `CheckExecutor(config)`: a `database_setup` that fails | `DatabaseSetupError` | `DatabaseError`, DuckDB's error |
| `CheckExecutor(config)`: a `database_accessor` that isn't attached | `DatabaseError` | |
| `CheckExecutor(config)`: an extension that can't be installed or loaded | `ExtensionError` | |
| `CheckExecutor(config)`: a `log_path` that can't be written | `KoalityError` | |
| `executor.run()`, `create_checks(config)`: a check its type rejects (e.g. `distinct: true` with `check_column: "*"`, a `DateGapCheck` or rolling check without a date filter), which `koality validate` reports as an invalid configuration | `KoalityError` | |
| `executor.run()`: a missing table, data that can't be loaded, results that can't be written | `DatabaseError` | |

`Config.model_validate` (pydantic's) raises pydantic's `ValidationError`, and an included file that can't be read an
`OSError`.

```python
from pathlib import Path

from koality import CheckExecutor
from koality.exceptions import ConfigError, DatabaseError, KoalityError
from koality.models import Config

try:
    config = Config.from_yaml(Path("checks.yaml").read_text(), path="checks.yaml")
    with CheckExecutor(config) as executor:
        executor.run()
except ConfigError as e:
    print(f"The configuration is invalid: {e}")
except DatabaseError as e:
    # The database's own error is its __cause__
    print(f"The database failed: {e}")
except KoalityError as e:
    print(f"The run stopped: {e}")
```

koality logs to the `koality` logger and leaves configuring logging to the application. It escapes the control
characters of text from the data or a server in its messages, but a record's exception (`exc_info`, e.g. for an error
tracker) is the error as it is, whose message may quote a value of the checked data with its control characters (e.g.
an escape sequence that clears a terminal, or a line break that starts a line of its own in a CI log). koality's own
outputs escape them (the CLI's log, `log_path`, the reports and the alerts); what an application's handlers write is
the application's to decide. `koality.utils.EscapingFormatter`, which the CLI's log uses, escapes them:

```python
import logging

from koality.utils import EscapingFormatter

handler = logging.StreamHandler()
handler.setFormatter(EscapingFormatter(logging.BASIC_FORMAT))
logging.getLogger("koality").addHandler(handler)
```

### 3. Run Checks via CLI

```bash
koality run --config_path checks.yaml
```

`koality run` exits with `0` if all checks passed, `1` if one failed and `2` on an error; see
[exit codes](results.md#exit-codes).

#### Override Configuration at Runtime

Use the `--overwrites` (`-o`) option to override configuration values without modifying the YAML file:

```bash
# Override a filter value (e.g., run for a specific date instead of "yesterday")
koality run --config_path checks.yaml -o defaults.filters.partition_date=2023-06-15

# Override multiple values
koality run --config_path checks.yaml -o defaults.filters.partition_date=2023-06-15 -o check_bundles.orders_checks.0.upper_threshold=0.01

# Override other defaults
koality run --config_path checks.yaml -o defaults.monitor_only=true

# Override filter fields (column, operator, etc.)
koality run --config_path checks.yaml -o defaults.filters.partition_date.column=OTHER_DATE_COL

# Override at bundle level (only affects that bundle)
koality run --config_path checks.yaml -o check_bundles.orders_checks.filters.partition_date=2023-06-15

# Override at check level (only affects specific check by index)
koality run --config_path checks.yaml -o check_bundles.orders_checks.0.table=orders_archive
```

Overwrites applied to global defaults propagate to all checks automatically.

#### Run Some of the Checks

`--bundle`, `--check-type` and `--tag` select the checks to run, e.g. an orchestrator task per table, or the cheap
checks hourly and the expensive ones nightly from one configuration; `--exclude-tag` leaves checks out:

```bash
koality run --config_path checks.yaml --bundle orders_checks
koality run --config_path checks.yaml --check-type CountCheck
koality run --config_path checks.yaml --tag nightly
koality run --config_path checks.yaml --exclude-tag nightly
```

Each option can be given several times (a check matches one of its values), and a check has to match each option
given. Only the selected checks are fetched for, run, written to `result_table`, reported and alerted about. A
bundle, check type or tag the configuration doesn't have, or a selection without checks, is an error (exit code `2`),
as a typo would otherwise run nothing, or everything. A check's `tags` are names of your own, set on the check or in
the `defaults` (a check's own replace them):

```yaml
check_bundles:
  - name: orders
    defaults:
      table: orders
      filters:
        day: {column: order_date, value: yesterday, type: date}
      tags: [hourly]
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 100
      - check_type: DriftCheck
        check_column: revenue
        method: psi
        reference_days: 28
        upper_threshold: 0.2
        tags: [nightly]
```

`koality explain` takes the same options; `koality validate` validates the whole configuration.

#### Run a Range of Days

`--from` and `--to` run the checks once per day of a range, oldest first, in one call: a backfill after an outage, a
first look at how the thresholds would have done, or the history `adaptive_thresholds` need (`min_history` earlier
results; with `period`, of every `period`th day), e.g. without alerts:

```bash
koality run --config_path checks.yaml --from 2024-01-01 --to 2024-01-31 --no-alerts
koality run --config_path checks.yaml --from today-30 --to yesterday
```

- **The days:** each day moves the run by the days between it and the checks' date filter (`type: date`), which every
  selected check needs, with a value on one day (leave others out with `--bundle`, `--check-type` or
  `--exclude-tag`). The date filters' values (also a `MatchRateCheck`'s `filters_left` and `filters_right`) move to
  the day, and relative dates (e.g. `today-7` of a `parse_as_date` filter) by as many days, so they keep their
  distance to the date filter's day; fixed dates of other filters stay. A `SchemaCheck` reads the table's current
  columns on each day.
- **Adaptive thresholds:** a day's results are written to `result_table` before the next day's checks run, so the
  later days' `adaptive_thresholds` read the earlier days'.
- **One run:** one `database_setup`, one report (`--format`; a JUnit test case's name ends with its day) and one
  alert of all days' checks, one block in `log_path`, and the exit code of the worst day. A day that stops with an
  error stops the run with `2`: the earlier days' results are written, and the report (which says on which day the
  run failed), the checks' alert, the error's alert and `log_path` (`ERROR: the run failed with <error type> on <day>,
  ...`) have them. Each check of the JSON report has the `insert_timestamp` of its day's rows.

### 4. Validate Configuration

Validate your configuration file without executing checks:

```bash
koality validate --config_path checks.yaml
```

The configuration is loaded as `koality run` loads it, so pass the same `-o` overwrites, `--var` values of its
[`variables`](configuration.md#variables) and `-dsv` variables (or set `DATABASE_SETUP_VARIABLES`); an undefined
`${VAR_NAME}` where `variables` apply in a configuration that declares them is reported as an error. A `-dsv` variable
of `database_setup` that isn't given is only a warning, as `database_setup` doesn't run (an error with `--connect`), so
a job without secrets can validate the configuration.

With `--connect`, koality also runs `database_setup` and binds the queries a run would send, without reading any data,
so that it fails where the run would ([#650](https://github.com/ottogroup/koality/issues/650)):

- **At the source:** each table's fetch query, each query of the aggregates
  [computed at the source](configuration.md#computing-aggregates-at-the-source), each `FreshnessCheck`'s and
  `DateGapCheck`'s source query, and each query of a two-table check's side in another database. A DuckDB catalog
  (a DuckDB file, Postgres, MySQL, SQLite, ...) binds a `LIMIT 0` of it, which DuckDB plans without reading rows;
  BigQuery gets a dry run, Snowflake and Redshift an `EXPLAIN`.
- **In DuckDB:** each check's own queries (its data check and its value), on empty tables with the columns and types
  the source's queries return, or without a `database_accessor` on the tables themselves. So a type error (e.g. a
  regex of a number) or a function DuckDB lacks is found too, not only a missing table or column.

The problems of all checks are reported at once, each with the check and the error as the run reports it (its first
error: a query with two missing columns names one), variables' values masked:

```bash
koality validate --config_path checks.yaml --connect -dsv PROJECT_ID=my-gcp-project
```

```text
Error: Configuration 'checks.yaml' would fail when run:
- bundle 'orders', check 0 (NullRatioCheck): Failed to load data for table orders: Binder Error: Referenced column "amout" not found in FROM clause! Candidate bindings: "amount"
- bundle 'orders', check 2 (CountCheck): Failed to load data for table returns: Catalog Error: Table with name returns does not exist! Did you mean "orders"?
- bundle 'orders', check 3 (RegexMatchCheck): errored: amount is DECIMAL(18,2), not text, which a regex matches: set `cast: VARCHAR` on the check to match its text as DuckDB writes it (e.g. a DATE as 2024-01-31)
```

`koality validate` exits with `0` if the configuration is valid and `2` otherwise, like `koality run` for an invalid
configuration. A table's fetch that fails is reported for the checks whose own rows fail it. BigQuery's dry run, and
Snowflake's and Redshift's `EXPLAIN`, don't say the columns a query returns, so the checks' own queries on its data
aren't bound in DuckDB there: an error only DuckDB raises (e.g. a type error) shows in the run. A source whose backend
can't bind a query without running it has its tables and columns looked up by name instead. What only the diagnostics
read is looked up by name (the key columns, as a run fetches only those the table has, and without a
`database_accessor` a `CustomSqlCheck`'s `columns`). An error a query raises only on rows (e.g. a filter value that
can't be cast to its column's type, or a text that isn't a date) shows in the run only.

### 5. Print Resolved Configuration

View the fully resolved configuration (after default propagation) in different formats:

```bash
# YAML format (default)
koality print --config_path checks.yaml

# JSON format
koality print --config_path checks.yaml --format json

# Pydantic model representation
koality print --config_path checks.yaml --format model

# Custom indentation
koality print --config_path checks.yaml --format yaml --indent 4

# Preview configuration with overwrites applied
koality print --config_path checks.yaml -o partition_date=2023-06-15
```

Using `print` with overwrites is useful for verifying your overrides are applied correctly before running checks.
`print` shows `database_setup` with its `-dsv` placeholders, so a variable that isn't given is only a warning; with
`--show-secrets`, which fills them in, it's an error. Likewise for `explain`, which runs `database_setup` only with
`--connect` ([#916](https://github.com/ottogroup/koality/issues/916)).

### 6. Explain Checks and Their SQL

See what `koality run` would do, without reading any data: for each check its bundle, type, tables, thresholds,
filters (after defaults and `-o` overwrites), the query that checks its data exists, and the query that computes
its result. With a `database_accessor`, a run first fetches each source table's rows into an in-memory staging
catalog, once for all checks; those fetch queries follow the checks. Where checks of other days (e.g. a rolling
window's) read other columns, and fetching them apart reads fewer days times columns, each such set of days is a part
of the fetch: a query of its own, of its days and its checks' columns, staged as a table of its own that its checks
read. So a column isn't fetched for days no check reads it on. A source that can't filter rows itself (e.g. a CSV file)
is then read once per part.

```bash
koality explain --config_path checks.yaml

# Only some checks, as JSON (e.g. for tooling)
koality explain --config_path checks.yaml --bundle orders_checks --check-type NullRatioCheck --format json

# With the overwrites and variables of a run
koality explain --config_path checks.yaml -o partition_date=2024-01-01 -dsv PROJECT_ID=my-gcp-project
```

```text
Backend: duckdb (not connected; --connect uses the attached database's)
Data: fetched from 'my_db' into the staging catalog koality_stage (a run adds a unique suffix), where the checks read it
Time zone: UTC (a run's DuckDB session, unless database_setup sets another; to reproduce its queries, first: SET TimeZone = 'UTC';)

Bundle 'orders_checks', check 0: NullRatioCheck (order_id_null_ratio)
  Tables: orders
  Column: order_id
  Passes if the result is >= 0.0 and <= 0.0
  Filters:
    partition_date: date = '2024-01-01' (type date)
  ...

Fetch queries (one per source table, for all checks of the run, or a part per days that read other columns; a FreshnessCheck's latest value; a DateGapCheck's rows per day; the aggregate of a table in another database; without a database_accessor, a table's rows staged for the filters its source applies otherwise):

  orders:
    SELECT date, order_id
    FROM "my_db"."orders"
    WHERE (CAST(date AS DATE) = DATE '2024-01-01')
```

A line after `Data:` names the time zone a run's DuckDB session is in, its [`time_zone`](configuration.md#time_zone)
or else UTC (with `--connect`, the zone `database_setup` left the session in), with the statement to run first when
you copy a query into DuckDB, as a `TIMESTAMPTZ` date filter column's day depends on it: `Time zone: Europe/Berlin (a
run's DuckDB session; to reproduce its queries, first: SET TimeZone = 'Europe/Berlin';)`. In JSON, `time_zone`, and
`time_zone_configured` false without a `time_zone` ([#762](https://github.com/ottogroup/koality/issues/762)).

Without `--connect`, no database is contacted and the SQL is written for DuckDB; with
[`aggregate_at_source`](configuration.md#computing-aggregates-at-the-source), the checks computed at the source are
those a DuckDB source computes (the text says so; in JSON, `aggregates_assume_duckdb_source`), while a run fetches some
or all of their rows from a source that compares text by a collation (e.g. SQL Server, MySQL), casts otherwise (e.g.
BigQuery) or computes none (Redshift) ([#607](https://github.com/ottogroup/koality/issues/607)).
With `--connect`, `database_setup` runs as for `koality run`, the SQL is written for the attached database (e.g.
BigQuery's own SQL and literals) with the checks the source computes, and each fetch query (or, without a
`database_accessor`, each check's query) gets DuckDB's plan (`EXPLAIN`, which doesn't run the query); for Snowflake and
Redshift, their own `EXPLAIN`. For BigQuery, each fetch query gets a dry run instead, which BigQuery validates without
running it, for free: its plan shows the bytes the query would process, which is what a run is billed for.

For BigQuery, the queries' plans are followed by the run's estimate: the bytes processed and billed (at least 10 MiB
per query, as BigQuery's on-demand pricing bills). With `--price-per-tib` (e.g. `6.25`, your region's on-demand price
per TiB), it also shows their cost, and with `--compare-aggregate-at-source` the same with
[`aggregate_at_source`](configuration.md#computing-aggregates-at-the-source) the other way:

```bash
koality explain --config_path checks.yaml --connect --price-per-tib 6.25 --compare-aggregate-at-source
```

```text
Estimated cost (from the dry runs; each query billed for at least the source's minimum):
  With aggregate_at_source: false: 2 queries, 2.0 GiB (2147483648 bytes) processed, 2.0 GiB (2147483648 bytes) billed, about 0.0122 at 6.25 per TiB
  With aggregate_at_source: true: 3 queries, 2.0 GiB (2148532224 bytes) processed, 2.0 GiB (2157969408 bytes) billed, about 0.0123 at 6.25 per TiB
  Not included: the transfer of the fetched rows (BigQuery's Storage Read API), the rows a check computed at the source fetches when it fails, for its diagnostics, and the metadata (INFORMATION_SCHEMA) and result_table queries of a run (e.g. a SchemaCheck's column types, adaptive thresholds' history).
```

It estimates the queries' processing only (of the selected checks, with `--bundle`, `--check-type` or `--tag`): a query
BigQuery answers from its cache is free in a run (a dry run of it processes no bytes, so none are billed), the transfer
of the fetched rows (the Storage Read API) is billed apart, a check computed at the source that fails fetches its rows
afterwards, and a run's metadata queries (e.g. a `SchemaCheck`'s column types) and reads of `result_table` (adaptive
thresholds) aren't planned. With `--format json`, `cost` has the same numbers (`compared` for the other setting), and
each query's entry its `bytes_processed` and `bytes_billed` ([#405](https://github.com/ottogroup/koality/issues/405)).

`koality explain` exits with `0`, or `2` for an invalid configuration, an unknown `--bundle` or `--tag`, or (with
`--connect`) a failing `database_setup` or a query that can't be planned, e.g. because of a missing column; the
explanation is still printed, with the error at that query.

## Understanding Check Results

Each check's result has its value, thresholds and outcome (`SUCCESS`, `FAIL`, `WARN`, `MONITOR_ONLY` or `ERROR`). The
[results](results.md) page describes the fields, appending them to a `result_table`, and the log file.

## Next Steps

- Learn about [Configuration](configuration.md) options
- Explore the available [Checks](checks/index.md)
- Run koality on a schedule: [GitHub Actions](recipes/github-actions.md), [Airflow](recipes/airflow.md)
- See the [API Reference](machinery/index.md) for detailed documentation
