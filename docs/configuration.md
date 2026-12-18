# Configuration

Koality uses YAML configuration files to define data quality checks. This page describes the configuration schema and available options.

Which databases koality reads from, and how it reaches them, is described under [Databases](databases/index.md).

## Configuration Schema

```yaml
# An overview of the keys and their types, not a working configuration
name: string                    # Name of the configuration
variables:                      # ${NAME} placeholders' values: tables, results, filter values (optional)
  NAME: string                  # Its default (koality run --var NAME=value sets it), or null: --var must
extensions:                     # DuckDB extensions to install (if missing) and load (optional)
  - string                      # An extension's name, e.g. httpfs
  - name: string                # ... or its name and
    repository: string          #     repository: core, community, a host (aws.amazon.com), or a URL or path
extension_directory: string     # Where extensions are installed (optional, DuckDB's default otherwise)
database_setup: string          # SQL to set up database connections (optional)
database_accessor: string       # Database accessor prefix for tables (optional: tables in DuckDB itself)
time_zone: string               # The time zone of the run's days, e.g. Europe/Berlin (optional: UTC)

defaults:                       # Global default settings (optional)
  monitor_only: bool            # If true, checks don't fail the run
  severity: error | warning     # warning: crossing the thresholds warns (WARN) without failing the run
  missing_data: fail | warn | pass  # What filters that select no rows give (default: fail)
  result_table: string          # Table to store results (optional)
  keys_table: string            # Table to store failed checks' failing rows' keys (optional)
  keys_limit: int               # At most this many keys per check in keys_table (default: 10000)
  schema_table: string          # Table to keep the columns of SchemaChecks with expected: previous in (optional)
  result_accessor: string       # The attached database result_table, keys_table and schema_table are in (default: database_accessor)
  aggregate_at_source: bool     # Compute aggregate checks at the source, not on fetched rows (default: false)
  fetch_in_parts: bool          # Fetch a table in parts by days that read other columns (default: true)
  log_path: string              # File path to write failed checks log (optional)
  log_mode: overwrite | append  # How runs write log_path (default: overwrite)
  identifier_format: string     # How to format identifier in results (optional)
  identifier_placeholder: string  # The identifier of a naming-only identifier filter's results (default: ALL)
  verbose: bool                 # Log each query koality sends at DEBUG level (default: false)
  alerts: [...]                 # Slack, Teams or webhook messages when checks fail or error (optional)
  filters:                      # Default filters applied to all checks
    <filter_name>:
      column: string            # Column to filter on
      value: any                # Filter value (use null for IS NULL)
      type: date | identifier | other  # Filter type
      operator: string          # Comparison operator (default: "=")
      parse_as_date: bool       # Parse value as date (default: false)
      format: string            # The date filter's column's format: a strptime format, epoch_s or epoch_ms (optional)
      each: bool                # An identifier filter's result per listed value, or with "*" per value (default: false)
      max_identifiers: int      # The most values each with value "*" takes, more: an ERROR (default: 100)

include: [string]               # Files of more bundles: paths or glob patterns relative to this file (optional)
check_bundles:                  # List of check bundles (optional with include)
  - name: string                # Bundle name, each bundle its own
    defaults:                   # Default arguments for checks in this bundle
      table: string
      check_column: string
      filters: {...}            # Bundle-level default filters
      # ... other defaults
    checks:                     # List of checks
      - check_type: string      # Type of check (required)
        check_column: string    # Column to check (required, here or in defaults); "*" counts rows (CountCheck, RelCountChangeCheck, RelChangeCheck)
        filters: {...}          # Check-level filters (merged with defaults)
        drop_filters: [string]  # Names of the defaults' filters the check doesn't take (optional; or in bundle defaults)
        cast: string | {...}    # Read columns as types, TRY_CAST: a type of check_column, or column: type (optional)
        extra_info: string      # Appended to the failure message (optional)
        date_info: string       # Shown after the date in the failure message (optional)
        tags: [string]          # Names to select checks by: koality run --tag, --exclude-tag (optional)
        metric_name: string     # The check's metric name instead of the generated one (optional; never in defaults)
        monitor_only: bool      # As in the defaults, also severity, missing_data (optional)
        adaptive_thresholds: {...}  # Thresholds from the check's history in result_table (optional)
        diagnostics:            # What a failed check reports about its data (optional; or false to turn off)
          enabled: bool         # Default: true
          sample_size: int      # How many values to list (default: 10)
          key_columns: [string] # Also list the failing rows' keys (optional)
        # ... the check type's own arguments, see its page
```

Unknown keys are rejected, so a typo such as `uper_threshold` fails validation instead of being ignored, and so is a
key written twice in a mapping (e.g. a second `checks:` of a bundle), which YAML 1.2 forbids. Keys in
`defaults` and in a bundle's `defaults` must be arguments some check type takes from the defaults; each applies to the
checks whose type has that argument (e.g. `table` is not applied to `MatchRateCheck`), and must apply to at least one
of them. Some arguments are a check's own and never come from the defaults, as they'd make every check alike: e.g.
`metric_name`, a `ValueSetCheck`'s `direction` and `reference_days`, a column check's `window_days` (not a
`DateGapCheck`'s), a `RollingValuesInSetCheck`'s `rolling_days`, a `CustomSqlCheck`'s `name` and `sql` (each check
type's page says which). In the defaults, one that no check type takes from there is an unknown key (`'direction' (an
argument of ValueSetCheck that isn't taken from the defaults: set it on the check)`); one that another check type
takes from there (e.g. `window_days` for a `DateGapCheck`) is rejected if none of the checks it applies to takes it.
Run-level settings such as `result_table`, `keys_table`, `schema_table`, `log_path`, `log_mode` and `verbose` are only allowed in the top-level `defaults`.
Each bundle needs its `checks`; `koality validate` and `koality run` warn about a configuration without any check.

### Editor support

koality publishes the configuration's [JSON Schema](schema.json) (`koality schema` prints it for the installed
version), which gives completion, hover information and inline errors (an unknown key, a misspelled check type, a
threshold that isn't a number) while editing. With this first line, editors using the YAML language server pick it up
(VS Code with Red Hat's YAML extension, JetBrains IDEs, Neovim, Helix, …); `koality init` writes it:

```yaml
# yaml-language-server: $schema=https://ottogroup.github.io/koality/schema.json
name: my-checks
```

Without the comment, map your configuration files to the schema in the editor's settings, e.g. in VS Code:

```json
"yaml.schemas": {
  "https://ottogroup.github.io/koality/schema.json": ["checks*.yaml", "dqm/*.yaml"],
  "https://ottogroup.github.io/koality/bundle-schema.json": ["dqm/bundles/*.yaml"]
}
```

In JetBrains IDEs, add the URL under Settings → Languages & Frameworks → Schemas and DTDs → JSON Schema Mappings.
The schema follows koality's merging of defaults: a check's fields may come from its bundle's or the global defaults,
so only `check_type` is required on every check (and a `check_type` set in the global or a bundle's defaults isn't
understood by the schema, though koality accepts it).

A file of bundles that `include` reads (see [Bundles in files of their own](#bundles-in-files-of-their-own)) has a
[schema of its own](bundle-schema.json) (`koality schema --included`): a bundle or a list of bundles, with the same
checks and defaults:

```yaml
# yaml-language-server: $schema=https://ottogroup.github.io/koality/bundle-schema.json
name: orders
checks:
  - {check_type: CountCheck, table: orders, check_column: "*", lower_threshold: 1}
```

## Database Connection

The `database_setup` and `database_accessor` fields work together to configure how Koality connects to your data.
Both are optional, as is `defaults`: left out or empty (e.g. `database_accessor:`), the checks read tables in DuckDB
itself (e.g. views over files, or tables of a connection passed to `CheckExecutor`), and take no defaults.

### database_setup

A SQL string that is executed when the `CheckExecutor` is initialized (if no custom DuckDB client is provided). Use this to:

- Attach external databases
- Create secrets
- Configure connection settings

A relative path in `database_setup` (e.g. `ATTACH 'shop.duckdb' AS shop`) is relative to the directory koality runs
in, not to the configuration's file (unlike `include`). Run from another directory, DuckDB creates a new, empty
database there, and the checks don't find their tables. koality warns when an `ATTACH` created a database at a
relative path, but only on that run (or `validate --connect`, `explain --connect`): the next one finds the (empty)
file. Attach a database you only read with `(READ_ONLY)` (`ATTACH 'shop.duckdb' AS shop (READ_ONLY)`): a missing
file is then an error that names the path.

Extensions are best declared in `extensions` (see [DuckDB extensions](#duckdb-extensions)) rather than with
`INSTALL`/`LOAD` in `database_setup`, which downloads them again in every fresh environment, such as a new container.

### database_accessor

The name/alias of the attached database. This is used to:

- Identify the database provider type (e.g., "bigquery")
- Prefix table references in queries
- Route queries through the appropriate execution method

For attached databases other than BigQuery, a check's `table` is read from the `database_accessor` catalog,
so no `USE` statement is needed in `database_setup` to read source tables. With `database_accessor: warehouse`:

| `table`                  | Reads from                        |
|--------------------------|-----------------------------------|
| `orders`                 | `warehouse`, its default schema   |
| `sales.orders`           | `warehouse.sales.orders`          |
| `warehouse.orders`       | `warehouse`, its default schema   |
| `other.sales.orders`     | `other.sales.orders` (as given)   |

A three-part name is always unambiguous: write `warehouse.<schema>.<table>` if a schema has the same name as the
catalog. Dots separate name parts, as in SQL; double-quote a part that contains a dot, e.g. `table: '"my.orders"'`.

If a table without a schema (e.g. `orders`) does not exist in the `database_accessor` catalog and that catalog is
the session's current database (e.g. `database_accessor: memory`, or after `USE warehouse`), Koality logs a warning
and reads a `TEMP` table of that name instead. It never reads a table from any other catalog.

For BigQuery, `table` (e.g. `dataset.table` or `project.dataset.table`) is put in backticks, part by part if a part
is quoted. Quote the ID of a domain-scoped project, which has a dot: `` `example.com:shop`.sales.orders ``.

### time_zone

koality's days are UTC days by default. A team whose data is in local days sets the time zone of the run's days, an
IANA name ([#687](https://github.com/ottogroup/koality/issues/687)):

```yaml
time_zone: Europe/Berlin
```

It is the zone of:

- `today`, `yesterday` and `tomorrow` (also in `--from/--to`), and the results' `DATE` without a date filter: a run
  at 08:00 in Sydney checks Sydney's yesterday;
- the DuckDB session while the checks run (`SET TimeZone` as a run starts, also on a connection passed to
  `CheckExecutor`, and set back to the session's own zone as it ends, also on an error), so a date filter takes a
  `TIMESTAMPTZ`'s (and an epoch `format`'s) day there;
- a [FreshnessCheck](checks/freshness.md)'s day: its end, and where a `TIMESTAMPTZ`'s rows are cut;
- timestamps without a time zone (and dates) a FreshnessCheck or [LagCheck](checks/lag.md) reads: their local time.

`INSERT_TIMESTAMP` and the reports' times stay UTC. Without `time_zone`, all of it is UTC, as before (a `SET TimeZone`
in `database_setup` then changes only the session's). BigQuery, Snowflake and Redshift compute a timestamp's day in
their own SQL and time zone, so `time_zone` is an error with them for now (when `koality run` reads from them; a
`result_accessor` there is fine); the databases DuckDB attaches take it.

### Computing aggregates at the source

With a `database_accessor`, koality fetches the rows its checks read (a day's partition, the columns they name) into an
in-memory staging catalog and computes every check there. Set `defaults.aggregate_at_source: true` to compute the values
of aggregate checks at the source instead: one query per table and filters, in the source's SQL (e.g. BigQuery's),
returns all of them in one row, so their rows are never transferred or held in memory. Checks whose filters differ only
in their identifier filter's value (e.g. those of [`each`](identifier_filters.md#a-result-per-value-each)) share one
query, with a row per value (`GROUP BY`); a value without rows has missing data without another query (with
`missing_data: pass`, a check whose value is defined on no rows, e.g. a count's 0, fetches its rows instead). It's off
by default, as whether it saves or costs depends on the configuration ([below](#does-it-cost-more)).

```yaml
defaults:
  aggregate_at_source: true
```

It applies to `CountCheck`, `NullRatioCheck`, `AverageCheck`, `MinCheck`, `MaxCheck`, `SumCheck`, `StddevCheck`,
`StringLengthCheck`, `ValueSetCheck` (but not with `reference_days` and `values_in_set`, nor with a `value_set` with a
number or boolean, compared as text with a text column, where DuckDB doesn't compute the aggregate, e.g. in BigQuery,
Snowflake, SQL Server or Athena; also the deprecated `ValuesInSetCheck`),
`RollingValuesInSetCheck` (with a query of its own over its window's days), `RangeRatioCheck`,
`RegexMatchCheck`, `DistinctRatioCheck` and `DuplicateCheck` (but not with composite keys, `check_columns`, in BigQuery
or Snowflake, whose texts of the values may differ where DuckDB's values don't, e.g. `0` and `-0`,
[#753](https://github.com/ottogroup/koality/issues/753), [#771](https://github.com/ottogroup/koality/issues/771));
the other checks' rows are fetched as before, for a table
only with the columns those checks read. The values are the same (the contract suite compares them on every source),
and so are the results, `result_table` and the reports. A check computed at the source that fails (or warns) and has
diagnostics to show (not e.g. a `CountCheck`, whose rows explain nothing) has its rows fetched after all checks ran,
only its columns and its filters', for its [diagnostics](results.md#diagnostics) and failing rows' keys (for
[`keys_table`](results.md#the-keys-table)); its value and result stay the source's. So a run whose checks pass fetches
no rows; if they can't be fetched, the result stands without diagnostics
([#238](https://github.com/ottogroup/koality/issues/238)). In BigQuery, `MinCheck` and a `RangeRatioCheck` without
`max_value` aren't computed at the source but on fetched rows: BigQuery's `MIN` returns NaN if any value is NaN, and a
comparison with NaN is false, while koality's values follow DuckDB, where NaN is larger than every number
([#385](https://github.com/ottogroup/koality/issues/385)); for the same reason a filter with `>` or `>=` a number on a
`FLOAT64` column (by `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`) or an expression of names other than columns (e.g.
`SAFE_CAST(x AS FLOAT64)`), or with a NaN value, isn't sent to BigQuery, which would
drop the NaN rows DuckDB selects: DuckDB applies it to the fetched rows, with or without `aggregate_at_source`
([#754](https://github.com/ottogroup/koality/issues/754)). So is a filter on an expression that BigQuery computes
otherwise: with `%`, `^` (an exclusive or there), an array's element by an index (`items[1]`, whose first is the 0th
there; but by `OFFSET()` or `ORDINAL()`; not a list like `['DE', 'AT']`) or a column in double quotes, a text there
([#860](https://github.com/ottogroup/koality/issues/860)), or a text with a backslash, an escape there (`'\\d'` is `\d`,
`\\d` in DuckDB; not a raw `r'\d'`) or triple-quoted (`'''a'''` is `'a'` in DuckDB)
([#938](https://github.com/ottogroup/koality/issues/938)); a check of such an expression isn't computed at the source
either, but on its fetched rows, which costs reading them
([#883](https://github.com/ottogroup/koality/issues/883)); a `FreshnessCheck`'s latest value of one is computed on
its rows up to its day, by the date filter's column, or on all rows without one
([#912](https://github.com/ottogroup/koality/issues/912)). Neither is a check with a
[`cast`](#reading-columns-as-another-type), as BigQuery's `SAFE_CAST` converts some text otherwise than DuckDB's
`TRY_CAST`. Likewise where a source compares text by a collation, by default case-insensitively, where DuckDB compares
exactly: in SQL Server, a check with a filter on a text value, a `ValueSetCheck` with text values or a
`RangeRatioCheck` with a text bound isn't computed at the source, and in SQL Server, MySQL and MariaDB neither is a
check counting distinct values (`DuplicateCheck`, `DistinctRatioCheck`, a distinct `CountCheck`, a `ValueSetCheck`
with `reference_days`), also on a numeric column, whose type koality doesn't look up for it
([#476](https://github.com/ottogroup/koality/issues/476)); `koality explain` shows this with `--connect`, which finds
the source's type. BigQuery compares, groups and counts text by a column's collation (`COLLATE 'und:ci'`, also set
by the table's or dataset's `DEFAULT COLLATE`), under which `'OK' = 'ok'`; koality reads it from
`INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` (of every table a wildcard table matches). A text filter on such a column with
`=`, `IN` or `LIKE`, which selects more rows there, is sent and applied again in DuckDB; one with `!=`, `NOT IN`,
`NOT LIKE`, `<`, `<=`, `>` or `>=`, which selects fewer, is applied in DuckDB only, with or without
`aggregate_at_source`. And as in SQL Server, on a table with such a column, a check with a text filter on it, a
`ValueSetCheck` with text values, a `RangeRatioCheck` with a text bound or a check counting distinct values isn't
computed at the source; a `FreshnessCheck`'s or `DateGapCheck`'s rows with such a filter are fetched. So too where the
lookup fails ([#508](https://github.com/ottogroup/koality/issues/508),
[#756](https://github.com/ottogroup/koality/issues/756); verified against BigQuery). The types and collations are
looked up once per table and run (also by `koality explain --connect`, whose cost estimate leaves that query out), only
for a table with a text filter, a `>` or `>=` filter on a number, or (with `aggregate_at_source`) such a check.
Snowflake likewise, by a column's collation (e.g. `COLLATE 'en-ci'`, also set by the table's, schema's, database's
or account's `DEFAULT_DDL_COLLATION` when the column was added; any but `utf8`, as `en` sorts and compares otherwise
too), which koality reads from `DESCRIBE TABLE` with the column types, once per table and run; where that fails, the
types come from `INFORMATION_SCHEMA`, which doesn't tell the collations, and the checks are computed as of a table
with such a column ([#963](https://github.com/ottogroup/koality/issues/963); unverified against Snowflake). Its text
filters with `!=`, `NOT IN`, `NOT LIKE`, `<`, `<=`, `>` or `>=` are applied in DuckDB only on any text column
([#756](https://github.com/ottogroup/koality/issues/756)). If a source can't run a query (e.g. a function it lacks),
koality runs its aggregates in parts to find those that fail (unless it can't even count the rows), logs a warning
naming their checks, and fetches only those checks' rows instead ([#559](https://github.com/ottogroup/koality/issues/559)).
`koality explain` shows the queries. Without a `database_accessor`, the checks read the source directly, so the
setting changes nothing.

#### Does it cost more?

For a source that bills per query, such as BigQuery (on-demand: the bytes of the columns a query scans, at least 10 MiB
per query), the number of queries a run sends matters, and the setting changes it:

- **It saves** the transfer of the rows out of the source (in BigQuery, the Storage Read API's charge per byte read),
  koality's memory and time. A table whose checks are all computed at the source, with one set of filters (e.g. the
  day), is scanned once either way, with only a row instead of the day's rows coming back.
- **It costs more** when a table is scanned more often:
    - a table with checks that aren't computed at the source (e.g. a `QuantileCheck`, `IqrOutlierCheck` or
      `MatchRateCheck`) is scanned by the aggregate query and again by the fetch of those checks' rows;
    - checks of a table whose filters differ in more than their identifier filter's value (e.g. a status filter of
      one check) share one fetch query today, with their conditions combined; at the source, each such set of filters
      is a query of its own, each scanning the day again (checks differing only in the identifier filter's value
      share one, [above](#computing-aggregates-at-the-source));
    - a failed check with diagnostics has its rows fetched afterwards, another scan of its table.

To compare, run `koality explain --connect --compare-aggregate-at-source` (add `--price-per-tib` for the cost): for
BigQuery, it adds up the bytes of each query's dry run (free) with the setting on and off
([estimating a run's cost](getting-started.md#6-explain-checks-and-their-sql)). For databases DuckDB
attaches (e.g. Postgres) or files, nothing is billed per query; the setting then trades the rows' transfer and memory
for more queries.

### Fetching a table in parts

With a `database_accessor`, a table is fetched once for all its checks: the columns they read, of the rows their filters
select. Where checks of other days read other columns, e.g. a `RelCountChangeCheck` with `rolling_days: 30` (the date
column of 31 days) next to `NullRatioCheck`s of the day (many columns of one day), each set of days is a part of the
fetch: a query of its own, of its days and its checks' columns, staged as a table of its own that its checks read
([#669](https://github.com/ottogroup/koality/issues/669)). That's done only where it reads fewer days times columns
than one query; a table whose checks read the same days keeps its one query. `koality explain` shows the parts.

- **It saves** memory and time, and at a source that skips the rows of other days (e.g. a BigQuery table partitioned
  by the date, Parquet files with row-group statistics), the bytes read: the day's columns aren't read for the window.
- **It costs more** at a source that can't skip rows by their date (e.g. a CSV file, a table without an index or
  partitions on the date column): it's scanned once per part. Each part is a query of its own too: BigQuery bills at
  least 10 MB per query, and a table changing between the parts' queries (still being loaded) may give the parts'
  checks different rows.

`fetch_in_parts: false` keeps a table's one fetch: in the `defaults` for every table, or in a bundle's defaults or a
check, which keeps the one fetch of the check's tables (any check of a table with it does):

```yaml
check_bundles:
  - name: events
    defaults:
      table: events_csv       # a view of CSV files, read once per query
      fetch_in_parts: false
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

### DuckDB extensions

`extensions` lists the DuckDB extensions a config needs. When koality creates its connection, it installs each one
that is not installed yet, or is installed from another repository than the one it names (e.g. by DuckDB on first use,
from `core`), then loads it, before `database_setup` runs. An extension is written as its name, or with
the repository to install it from: `core` (DuckDB's default), `community`, a repository host DuckDB knows (e.g.
`aws.amazon.com` for AWS's [`athena`](databases/aws.md#amazon-athena)), or the URL or path of a custom repository
(write a relative path with a slash, e.g. `./repository`, or it is read as a repository name).

```yaml
extensions:
  - httpfs
  - name: bigquery
    repository: community
extension_directory: /opt/duckdb/extensions   # optional
```

DuckDB installs extensions into `extension_directory`, by default `~/.duckdb/extensions`, in a subdirectory per
DuckDB version and platform. A relative `extension_directory` is relative to the working directory koality runs in,
not to the config file. DuckDB also installs and loads some core extensions, such as `httpfs` or `postgres`,
automatically when they are first used, downloading them if they are missing; community extensions such as `bigquery`
must be declared (or installed in `database_setup`).

**Running without network access.** `koality setup` installs the declared extensions without running checks, and
loads each to check that it works with the installed DuckDB version:

```bash
koality setup --config_path checks.yaml
```

Afterwards `koality run` only loads them, so it needs no access to the extension repositories. An extension DuckDB
installs automatically (e.g. `httpfs` for an `s3://` path) is still downloaded at run time if it isn't declared, so
declare every extension a run needs to run it offline. Run `koality setup` where the environment is built:

- **Docker:** in the Dockerfile, so the extensions are part of the image instead of being downloaded at every
  container start. Build the image for the platform it runs on, and run checks as the same user (or with the same
  `extension_directory`), since extensions are looked up in that directory.

    ```dockerfile
    COPY checks.yaml .
    RUN koality setup --config_path checks.yaml
    CMD ["koality", "run", "--config_path", "checks.yaml"]
    ```

    An image that runs many configurations, each mounted or passed in when the container starts, has none to set up
    from: `koality extensions install` installs extensions by name instead, each as `NAME` or `NAME@REPOSITORY`
    (`core` by default, `community`, a repository host such as `aws.amazon.com`, or a URL or path), and `koality
    extensions list` shows what the image has. Each configuration still declares the extensions it needs, which the
    run then only loads.

    ```dockerfile
    RUN koality extensions install bigquery@community httpfs
    ENTRYPOINT ["koality", "run", "--config_path", "/checks/checks.yaml"]
    ```

- **CI:** in a step before the run. Don't restore a cache of `extension_directory` in a job that holds the
  warehouse's credentials, which another run could have poisoned (see the
  [GitHub Actions recipe](recipes/github-actions.md#notes)).

Extensions are installed per DuckDB version: after upgrading DuckDB, run `koality setup` again. If an extension
fails to load, e.g. because it was built for another DuckDB version, `koality setup --force` reinstalls it. When an
extension's `repository` changes in the config, koality reinstalls it from the new one (logged at INFO); a run that
can't (e.g. offline) loads the installed copy with a warning, where `koality setup` fails. Without a `repository`, an
installed extension is kept, wherever it is from. Configurations that share an `extension_directory` (e.g. in one
image) must name the same repository for an extension, or each run reinstalls it. Extensions from a custom repository
must be signed (e.g. a mirror of `core` or `community`), since koality does not enable DuckDB's
`allow_unsigned_extensions`.

`extensions` and `extension_directory` only apply to connections koality creates; a `CheckExecutor` given its own
DuckDB client uses it as it is.

#### Nightly extension builds

A fix in a core extension, e.g. one of those the [MySQL](databases/mysql.md) and
[PostgreSQL](databases/postgres.md) pages name, reaches the extension's `main` branch before a DuckDB release ships it
in `core`. DuckDB's `core_nightly` repository has builds of `main` for the installed DuckDB version, signed as `core`'s
are; use it for a fix you need that isn't released yet:

```yaml
extensions:
  - name: mysql
    repository: core_nightly
extension_directory: /opt/duckdb/koality-extensions   # optional: keeps other DuckDB programs on core's build
```

A nightly build has everything merged into the extension's `main`, not only the fix: changes not released yet, which
can have bugs of their own, and it changes from day to day. In DuckDB's default `extension_directory`, it replaces
the build every other DuckDB program of the user loads; a directory of koality's own keeps them on `core`'s.

`koality setup` (or `koality run`) installs it once and then keeps it, also if DuckDB installed the extension from
`core` before. For a newer build, run `koality setup --force` (or `koality extensions install --force
mysql@core_nightly`), or DuckDB's `UPDATE EXTENSIONS` with the same `extension_directory`, which updates each extension
from the repository it was installed from. A Python process that loaded the extension before keeps the build it
loaded; a new one loads the new build. Once a DuckDB release has the fix, go back to `core`: write `repository: core`
(or drop the `repository` and run `koality setup --force`), and koality reinstalls the extension from it. Don't also
`INSTALL` the extension in `database_setup`: DuckDB refuses to install it from `core` over a copy from `core_nightly`
(or the other way round) without `FORCE`.

### Secrets

Credentials for attached databases and object storage are [DuckDB secrets](https://duckdb.org/docs/stable/configuration/secrets_manager).
Create them in `database_setup`, after the extension that provides the secret type is loaded:

```yaml
extensions:
  - httpfs
database_setup: |
  CREATE SECRET (TYPE s3, PROVIDER credential_chain);
```

Or create a persistent secret once, outside koality, e.g. in the DuckDB CLI:

```sql
CREATE PERSISTENT SECRET my_s3 (TYPE s3, PROVIDER credential_chain);
```

DuckDB stores persistent secrets unencrypted in `~/.duckdb/stored_secrets` and loads them in every connection, so
`database_setup` doesn't need to repeat them. In a container, a persistent secret must be created in (or mounted
into) the image, and prefer a provider such as `credential_chain` over a key written into the secret.

A configuration is code: `database_setup` runs with these credentials whatever SQL it says. Run only configurations
you trust; see the [Security model](security.md).

### Examples

**DuckDB (in-memory with local file):**

```yaml
name: local_checks
database_setup: |
  ATTACH 'warehouse.duckdb' AS warehouse;
database_accessor: warehouse
```

**Google Cloud BigQuery:**

```yaml
name: bigquery_checks
extensions:
  - name: bigquery
    repository: community
database_setup: |
  ATTACH 'project=my-gcp-project' AS bq (TYPE bigquery, READ_ONLY);
  SET bq_query_timeout_ms = 1800000;   -- fail a query BigQuery doesn't complete in 30 minutes
database_accessor: bq
```

When using BigQuery, Koality automatically:

- Uses `bigquery_query()` for SELECT operations (supports views)
- Uses `bigquery_execute()` for write operations (INSERT, CREATE, etc.)
- Maps DuckDB types to BigQuery types (e.g., VARCHAR → STRING, NUMERIC → FLOAT64)

**A timeout for BigQuery queries.** The extension waits for a query job without limit by default
(`bq_query_timeout_ms` is `0`), so a job that is stuck or queued for long (e.g. without free slots) blocks the run
until something else, such as the CI job's timeout, kills it, without an error koality could report or alert about.
`SET bq_query_timeout_ms` in `database_setup` fails a query that BigQuery doesn't complete in time instead: the run
errors (exit code 2) and sends its alerts, and koality doesn't retry it as it does a transient error. Reaching the
timeout stops waiting, but doesn't cancel the job in BigQuery
([#374](https://github.com/ottogroup/koality/issues/374)). Choose it well above your longest fetch, which
`koality explain --connect` estimates in bytes. It also bounds the writes of `result_table` and `keys_table`: a
timed-out write may still complete in BigQuery, so check the table before running the day again, or its results are
written twice. The extension keeps the setting for the whole Python process, so in Python it also applies to other
DuckDB connections, e.g. another executor's.

### Database Setup Variables

The `database_setup` field supports dynamic variable substitution using `${VAR_NAME}` syntax, of secret values that
are masked in koality's output (for the names of schemas or datasets in the checks, see [Variables](#variables)).
This is useful for:

- Using different GCP projects per environment (dev/staging/prod)
- Keeping sensitive configuration out of YAML files
- Enabling reusable configurations across different contexts

**Using CLI option (`-dsv`):**

```bash
# Single variable
koality run --config_path checks.yaml -dsv PROJECT_ID=my-gcp-project

# Multiple variables
koality run --config_path checks.yaml -dsv PROJECT_ID=prod-project -dsv DATASET=analytics
```

**Using environment variable:**

```bash
# Comma-separated VAR=value pairs
DATABASE_SETUP_VARIABLES="PROJECT_ID=my-project,DATASET=prod" koality run --config_path checks.yaml
```

**Example configuration:**

```yaml
name: bigquery_checks
extensions:
  - name: bigquery
    repository: community
database_setup: |
  ATTACH 'project=${PROJECT_ID}' AS bq (TYPE bigquery, READ_ONLY);
database_accessor: bq
```

A variable's value is inserted as text, so inside a SQL string (`'${TOKEN}'`) a `'` in it has to be doubled:
`-dsv "TOKEN=Pa55''word"` (and a `"` inside a quoted identifier). koality masks a value in both spellings.

**Variable resolution order:**

1. CLI options (`-dsv`) take highest priority
2. Environment variable (`DATABASE_SETUP_VARIABLES`) is used as fallback
3. If a variable is referenced but not provided, an error is shown with a helpful hint; plain `koality validate`
   (without `--connect`), which doesn't run `database_setup`, only warns, so that a job without the secrets (e.g. a
   pull request's) can validate the configuration ([#884](https://github.com/ottogroup/koality/issues/884))

**Preview with print:**

The `print` command checks that all variables are defined, but shows `database_setup` as written, with its
`${VAR_NAME}` placeholders, so values passed as variables don't end up in terminals or CI logs. Add `--show-secrets`
to see the substituted SQL:

```bash
koality print --config_path checks.yaml -dsv PROJECT_ID=my-project --show-secrets
```

`koality run` masks variable values (of four or more characters) as `***` in its error messages, since an error in
`database_setup` may repeat the failing SQL, and in an errored check's message and diagnostics (its log, report and
alerts) and the errors it logs, since a query's error may repeat a value read from the data. So do `koality init`,
`validate --connect` and `explain --connect`. An error may show only a part of a value, which is masked too: each line
(of four or more characters) of a value of several lines, what's next to the `...` where the error (or a plan) is cut,
and the part of it in a word the error names (e.g. `syntax error at or near "..."`).

**Credentials:**

Prefer authentication that doesn't put credentials into `database_setup`, such as Application Default Credentials for
BigQuery, or [DuckDB secrets](https://duckdb.org/docs/stable/configuration/secrets_manager) created outside koality
(e.g. persistent secrets). If you do pass a token as a variable, set it through the `DATABASE_SETUP_VARIABLES`
environment variable rather than `-dsv`, which is visible in the process list and shell history.

## Variables

One configuration for several environments (dev and prod schemas or datasets, a schema per tenant): `variables`
declares the names of `${NAME}` placeholders with their values, which `--var NAME=value` replaces in `koality run`,
`validate`, `explain`, `print` and `setup` (and `Config.from_yaml(text, path, variables={...})` in Python; `setup`
only reads the extensions when a variable has no value):

```yaml
name: shop
variables:
  SCHEMA: analytics_dev     # the default; koality run --var SCHEMA=analytics reads (and writes) prod
  DAY: yesterday
defaults:
  result_table: ${SCHEMA}.dqm_results
  filters:
    partition_date: {column: order_date, value: "${DAY}", type: date}
check_bundles:
  - name: orders
    defaults:
      table: ${SCHEMA}.orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 100
      - check_type: MatchRateCheck
        left_table: ${SCHEMA}.orders
        right_table: ${SCHEMA}.customers
        join_columns: [customer_id]
        check_column: customer_id
        lower_threshold: 0.99
```

```bash
koality run --config_path checks.yaml --var SCHEMA=analytics
```

They're substituted, after the YAML is read (so a value can't add keys) and before the configuration is validated,
in these keys of the defaults, a bundle's defaults and the checks (also of the files `include` reads): `table`,
`left_table`, `right_table`, `left_accessor`, `right_accessor`, `result_table`, `keys_table`, `schema_table`,
`result_accessor`, `log_path`, a check's own SQL (`sql`, `condition`, `aggregate`, `aggregate_right`), and the value of
a filter of `filters`, `filters_left` and `filters_right` (text, or each text of a list); in `database_accessor`; and in
`database_setup`, whose other placeholders are its [secret variables](#database-setup-variables). Other keys are left
as they are. A configuration without `variables` (or with none) is read as before: a `${NAME}` outside
`database_setup` is text.

A filter's value is text with the variables' values in it, as a quoted value in YAML (e.g. a code `0123` compared
with a text column), and a date filter reads it as a date (e.g. `yesterday`). DuckDB casts the text for a numeric
column (`total_revenue >= '1000'`), but a source that runs the filter itself and doesn't cast it (BigQuery) refuses
it: write such a number in the filter itself.

- A variable written as `NAME:` (null) has no default: `--var NAME=...` must give it.
- A `${NAME}` that `variables` doesn't declare, a `--var` of a name it doesn't declare (e.g. a typo), and a value with
  a `${...}` placeholder are configuration errors (exit code 2).
- A declared variable's `${NAME}` in a key that doesn't take the variables (e.g. a `value_set`) stays as it is, with a
  warning of `koality validate`, `explain` and `run`; not in an alert's `url`, which takes environment variables.
- A variable's value isn't secret: `koality print`, `explain` and `validate` show the substituted values (and `print`
  no `variables`, as their values are in place, so that a `--var` for its output is refused rather than changing
  nothing), and `result_table` and the reports have the substituted table names. A secret,
  e.g. a token in `database_setup`, is a [database setup variable](#database-setup-variables): `-dsv` can't set
  one of `variables`, and an entry of the `DATABASE_SETUP_VARIABLES` environment variable with the name of one is
  ignored with a warning (and not masked), as the environment may hold it for another configuration.

## Global Defaults

Global defaults are applied to all checks unless overridden at the bundle or check level.

| Field               | Type   | Description                                                   |
|---------------------|--------|---------------------------------------------------------------|
| `monitor_only`      | bool   | If `true`, check failures don't fail the overall run          |
| `severity`          | string | `error` (default), or `warning`: crossing the thresholds warns (`WARN`) without failing the run |
| `missing_data`      | string | `fail` (default), `warn` or `pass`: what filters that select no rows give ([details](checks/index.md#missing-data)) |
| `result_table`      | string | Table to append check results to, resolved like a check's `table` ([details](results.md#the-result-table)) |
| `keys_table`        | string | Table to append failed checks' failing rows' keys to, a row each ([details](results.md#the-keys-table)) |
| `keys_limit`        | int    | At most this many failing rows' keys per check in `keys_table` (default: 10000) |
| `schema_table`      | string | Table that keeps the columns of the tables of `SchemaCheck`s with `expected: previous` ([details](results.md#the-schema-table)) |
| `result_accessor`   | string | The attached database `result_table`, `keys_table` and `schema_table` are in, if not `database_accessor`'s ([details](results.md#results-in-another-database)) |
| `aggregate_at_source` | bool | Compute aggregate checks' values at the source instead of fetching their rows ([details](#computing-aggregates-at-the-source)) |
| `fetch_in_parts` | bool | Fetch a table in parts where checks of other days read other columns (default: `true`); also of a bundle's defaults or a check ([details](#fetching-a-table-in-parts)) |
| `log_path`          | string | File path to write failed checks log                          |
| `log_mode`          | string | `overwrite` (default): the latest run's failures; `append`: a block per run ([the log file](results.md#the-log-file)) |
| `identifier_format` | string | How to format identifier in output (see below)                |
| `identifier_placeholder` | string | The identifier of the results of a naming-only identifier filter, with `identifier_format: filter_name` or `column_name` (default: `ALL`; [details](identifier_placeholder.md)) |
| `verbose`           | bool   | Log each query koality sends, at DEBUG level (default: `false`; [details](#verbose-output)) |
| `alerts`            | list   | Slack, Teams or webhook messages when checks fail or error ([details](results.md#alerts)); a bundle's `defaults.alerts` replaces them |
| `filters`           | object | Default filters applied to all checks (see Filtering section) |

### Identifier Format

The `identifier_format` option controls how the identifier filter value appears in check results and messages. Three options are available:

| Format        | Result Column | Value Format   | Example                               |
|---------------|---------------|----------------|---------------------------------------|
| `identifier`  | `IDENTIFIER`  | `column=value` | `shop_code=SHOP001`                   |
| `filter_name` | Filter name   | Value only     | Column: `SHOP_ID`, Value: `SHOP001`   |
| `column_name` | Column name   | Value only     | Column: `SHOP_CODE`, Value: `SHOP001` |

**Default**: `identifier`

An identifier filter with another `operator` than `=` names its results with it: `shop_code!=SHOP001`,
`shop_code IN (SHOP001, SHOP002)`, `shop_code LIKE SHOP%` (`!=SHOP001` ... with `filter_name` or `column_name`), see
[Identifiers of other operators](identifier_filters.md#identifiers-of-other-operators).

**Consistency requirement**: When using `filter_name` or `column_name` format, all identifier filters across all checks must use the same filter name or column name respectively. This ensures consistent column headers in results. The `identifier` format has no such restriction since it always uses `IDENTIFIER` as the column header.

**Every check needs an identifier filter** with `filter_name` or `column_name`, as its results are named in that
column: a check without one is a configuration error (`Check 'DuplicateCheck' in bundle 'products' is missing an
identifier filter. When identifier_format is 'column_name', every check must have a filter with type='identifier'.`).
A [naming-only identifier filter](identifier_filters.md#naming-only-identifier-filters) in the global `defaults`
(`shop_id: {column: shop_code, type: identifier}`, without a value) gives every check one; a check without a value
of it is named with the [identifier placeholder](identifier_placeholder.md) (`ALL` by default). So switching
`identifier_format` (e.g. with `-o defaults.identifier_format=column_name`) needs such a filter on every check.

With `column_name`, an identifier filter on a struct's field (`column: meta.shop`) names the field `META.SHOP`. BigQuery
column names can't have a dot, so a BigQuery `result_table` or `keys_table` names the column `META_SHOP`; other
databases keep `META.SHOP` ([#472](https://github.com/ottogroup/koality/issues/472)).

```yaml
defaults:
  identifier_format: identifier  # or "filter_name" or "column_name"
  filters:
    shop_id:
      column: shop_code
      value: SHOP001
      type: identifier
```

### Verbose output

`defaults.verbose: true` (or `koality run --verbose`, `-v`) logs each query a run sends before it runs: every check's
query, each table's fetch query, the aggregates computed at the source, a `FreshnessCheck`'s or `DateGapCheck`'s
source query and a two-table check's side in another database, at DEBUG level on the `koality.executor` logger, which
`koality run` then shows on stderr. In Python, `CheckExecutor(config, verbose=True)` logs them alike; configure that
logger's level (e.g. `logging.getLogger("koality.executor").setLevel(logging.DEBUG)`) to see them. The queries have
the filters' values in them.

## Check Bundles

Check bundles group related checks together and can define shared default arguments.

```yaml
check_bundles:
  - name: orders_quality
    defaults:
      table: orders
      filters:
        partition_date:
          column: order_date
          value: yesterday
          type: date
    checks:
      - check_type: NullRatioCheck
        check_column: customer_id
        upper_threshold: 0.01
```

### Bundles in files of their own

`include` adds the bundles of other files to `check_bundles`, so that one file holds the connection and the
defaults, and each table's (or team's) bundles are in files of their own:

```yaml
# checks.yaml
name: ecommerce_dqm
database_setup: |
  ATTACH 'warehouse.duckdb' AS warehouse;
database_accessor: warehouse
defaults:
  result_table: dqm_results
  filters:
    partition_date: {column: date, value: yesterday, type: date}
include:
  - bundles/*.yaml          # relative to this file
```

```yaml
# bundles/orders.yaml: a bundle, or a list of bundles
name: orders
defaults:
  table: orders
checks:
  - check_type: CountCheck
    check_column: "*"
    lower_threshold: 100
```

- `include` is a path or a glob pattern, or a list of them, relative to the directory of the file that includes them
  (an absolute path in it is taken as it is); `**` matches any subdirectories (e.g. `teams/**/*.yaml`). A pattern
  that matches no file (but the including one) is an error, as is an `include` that adds no bundle to a file without
  `check_bundles`.
- An included file must be in that directory or below it, also once symlinks are resolved, so that
  `koality validate` of a configuration someone else wrote reads only its own tree (see the
  [Security model](security.md)): a pattern naming a path elsewhere (e.g. `../shared/*.yaml`, an absolute path
  outside, or a symlink out of the directory) is an error, and a file or directory a glob matches that is a symlink
  out of it is left out, with a warning (but not a directory that only `**` would search). For a configuration you trust,
  `--include-outside` (of `run`, `validate`, `explain`, `print` and `setup`; `include_outside=True` of
  `Config.from_yaml` and `include_bundles`) reads such files too. A directory that several symlinks lead to (e.g. a
  symlink cycle's) is searched once. An included file's YAML error names its line and column where YAML gives them, but
  quotes neither the line nor what the error would quote of it (e.g. a key written twice). Nor does the error of a file that isn't recognizably a bundle: one with other keys than `name`, `defaults`
  and `checks`, without a name or checks, or without a known `check_type`, unless it has none (its checks may take the
  global defaults') and only known options. It suggests the closest valid name instead.
- The included bundles follow the file's own `check_bundles` (which are optional then), in the order of the
  patterns, each pattern's files sorted by path. A file matched twice is read once, and the including file itself,
  which a pattern such as `*.yaml` matches, isn't read as a bundle, however their paths spell them (e.g. in another
  case on a case-insensitive file system, or a hard link).
- An included file holds one bundle (a mapping) or a list of bundles, nothing else: no `defaults` of the whole
  configuration and no `include` of its own.
- The included bundles take the global defaults as the file's own do, and are validated with them: their names must
  differ from all others, also across files. A validation error of `koality run`, `validate`, `explain` or `print`
  lists the files of the bundles it's about.
- The CLI reads them as if they were written in `check_bundles`: `-o check_bundles.<name>...` reaches an included
  bundle, `koality explain --bundle <name>` selects one, `koality validate` validates them all, and `koality print`
  prints one configuration, with the included bundles in `check_bundles` and without `include`. In Python,
  `Config.from_yaml(text, path)` reads them relative to `path`'s directory (the current one without a path).

## Check Types

Each check type has [its own page](checks/index.md), with an example, its options, its value and the SQL it runs.

## Reading columns as another type

Raw and staging tables often keep dates, numbers or timestamps as text. `cast` reads a check's columns as a DuckDB
type, `TRY_CAST(column AS type)`, wherever the check reads them, so that e.g. a `RangeRatioCheck`, `QuantileCheck` or
`FreshnessCheck` works on them ([#455](https://github.com/ottogroup/koality/issues/455)). A value that can't be
converted is NULL.

```yaml
defaults:
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: raw_orders
    defaults:
      table: raw_orders
      cast:                         # the raw table's types, declared once for its checks
        amount: DECIMAL(18, 2)
        ordered_at: TIMESTAMP
    checks:
      - check_type: RangeRatioCheck
        check_column: amount        # read as TRY_CAST(amount AS DECIMAL(18, 2))
        min_value: 0
        max_value: 10000
        lower_threshold: 0.99
      - check_type: FreshnessCheck
        check_column: ordered_at
        unit: hours
        upper_threshold: 24
      - check_type: NullRatioCheck  # the share of amounts that aren't numbers (or NULL)
        check_column: amount
        upper_threshold: 0.01
      - check_type: NullRatioCheck  # the same column as text, a metric of its own
        check_column: amount
        cast: null                  # turns the defaults' off
        upper_threshold: 0.01
```

- **A type alone** (`cast: DATE`) is the type of the checked column, `check_column`, or of each of a `DuplicateCheck`'s
  `check_columns`; a mapping (`cast: {amount: DOUBLE}`) names the columns and their types. Column names are compared
  as DuckDB compares them, ignoring case.
- **Where:** a check's `check_column` (also of `DuplicateCheck`'s `check_columns`, `RelCountChangeCheck`,
  `RelChangeCheck`, `IqrOutlierCheck`, `DriftCheck` and `FreshnessCheck`), a `LagCheck`'s `start_column` and
  `end_column`, and the `{column:...}` columns of a `CustomSqlCheck`'s `sql` or a `ConditionCheck`'s `condition` (not
  a column written there by its name). The diagnostics show the values as converted. A check of two tables
  (`MatchRateCheck`, `ReconciliationCheck`, `RowDiffCheck`) and a `SchemaCheck` take no `cast`; a `DateGapCheck`'s
  column is its date filter's, which isn't cast.
- **Not the filters:** filter columns aren't cast (a date filter converts its column to a date itself), so that a
  source can still prune partitions by them. A `FreshnessCheck` whose date filter is on its own cast column bounds
  the day by the cast column, as a text that isn't a date would fail a conversion to a date; a value that doesn't
  convert then has no day, so a day of only such values is missing data.
- **Values that don't convert** aren't missing data: a check whose values are all NULL as converted fails on its
  value (e.g. a `FreshnessCheck`'s latest value is NULL), and `data_exists` only fails for a day without rows (or, for
  a `FreshnessCheck`, `IqrOutlierCheck` or `DriftCheck`, without values as they are).
- **Defaults:** in `defaults` or a bundle's `defaults`, `cast` merges key by key into a check's, the most specific
  type of a column winning; a column a check doesn't read is ignored, and `cast: null` turns them off.
- **Metric names:** a cast column's part of the generated metric name says its type, e.g.
  `amount_as_decimal_18_2_range_ratio`, so that a check of the text and one of the converted column don't share a
  result key or `adaptive_thresholds`' history; a `CustomSqlCheck`'s or `ConditionCheck`'s `name` is its own.
- **At the source:** with a `database_accessor`, the columns are fetched as they are and converted in DuckDB. With
  [`aggregate_at_source`](#computing-aggregates-at-the-source), a cast check is computed at a source DuckDB reads
  (e.g. Postgres) with `TRY_CAST`, but not in BigQuery or Snowflake, whose casts convert some text otherwise (e.g. a
  `DATE` of `2024-01-10 08:00` is NULL in BigQuery): its rows are fetched instead. A `FreshnessCheck` always reads its
  latest value at the source: in Snowflake with its `TRY_CAST`, which takes a text column only, in BigQuery with
  `SAFE_CAST` to BigQuery's type (e.g. `INT64` for `BIGINT`; `TIMESTAMP` for a `TIMESTAMP`, whose text without a time
  zone is read as UTC).

## Filtering

Checks support filtering using a structured `filters` configuration:

```yaml
- check_type: CountCheck
  table: orders
  check_column: "*"
  lower_threshold: 1
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
    shop_id:
      column: shop_code
      value: "SHOP01"
      type: identifier
```

### Filter Configuration

Each filter has the following properties:

| Property        | Type   | Required | Description                                                                                                                            |
|-----------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------------------|
| `column`        | string | Yes*     | The database column name to filter on                                                                                                  |
| `value`         | any    | Yes*     | The filter value (string, number, list of at least one value for IN operators, or `null` for IS NULL). For dates, supports inline offsets like `yesterday-2` |
| `operator`      | string | No       | SQL operator: `=`, `!=`, `>`, `>=`, `<`, `<=`, `IN`, `NOT IN`, `LIKE`, `NOT LIKE`. Default: `=`                                        |
| `type`          | string | No       | Filter type: `date`, `identifier`, or `other`. Default: `other`                                                                        |
| `parse_as_date` | bool   | No       | If `true`, parse the value as a date (supports relative dates). Default: `false`                                                       |
| `format`        | string | No       | Of the date filter: how its column holds the day, a strptime format (e.g. `"%Y%m%d"`), `epoch_s` or `epoch_ms` ([details](#date-filters))  |
| `each`          | bool   | No       | Of an identifier filter: a result per value of its list ([details](identifier_filters.md#a-result-per-value-each)). Default: `false`   |

*`column` and `value` are optional in defaults (global or bundle level) but must be set after merging. This allows defining partial filters in defaults that are completed at the check level.

### Filter Types

Koality supports three filter types:

| Type         | Purpose                                      | Limit         |
|--------------|----------------------------------------------|---------------|
| `date`       | Date filter for rolling checks               | One per check |
| `identifier` | Identifier for grouping results (e.g., shop) | One per check |
| `other`      | Regular filters                              | Unlimited     |

### Identifier Filters

Use `type: identifier` to mark the filter that identifies your data partition (e.g., shop, tenant, region):

```yaml
filters:
  shop_id:
    column: shop_code
    value: SHOP001
    type: identifier
```

The identifier value appears in check results and failure messages. How it's formatted depends on the `identifier_format` global setting.

With `each: true`, a check gives a result per value of the filter's list, as if written once per value:
see [A result per value](identifier_filters.md#a-result-per-value-each). With `value: "*"`, it gives a result per
distinct value of the column on the checked day, NULL included:
see [A result per distinct value](identifier_filters.md#a-result-per-distinct-value-each-with-value).

For more details about naming-only identifier filters and the `identifier_placeholder` option, see the guides:
[Naming-only identifier filters](identifier_filters.md#naming-only-identifier-filters) and
[Identifier placeholder](identifier_placeholder.md).

### Date Filters

When `type: date` is set, the value is automatically parsed as a date. Supported formats:

- **ISO dates**: `2024-01-15`, `20240115`; of a timestamp (e.g. `2024-01-15T06:00:00Z`) its date is taken
- **Relative dates**: `today`, `yesterday`, `tomorrow`
- **With inline offset**: `today-2`, `yesterday+1`, `tomorrow-3` (add or subtract days directly in the value)

A value that isn't a date is a configuration error. The date filter's value is its results' `DATE`, so it takes one
date, not a list; without a value (e.g. `value: null` with `operator: "!="`, any date), the results' `DATE` is the
day the check runs (UTC, or in [`time_zone`](#time_zone)). A run has one day, the one its checks are created on as it
starts, which relative dates are of too, also when it runs past midnight
([#464](https://github.com/ottogroup/koality/issues/464)).
`koality run --from/--to` runs a range of days, the date filter on each
([details](getting-started.md#run-a-range-of-days)).

The column is converted to a date (`CAST(column AS DATE)`): a `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` or ISO text. A
value of the column that DuckDB can't convert (e.g. an empty text) is an `ERROR` of the checks filtering on it; the
other checks run, also those of the same table. A `DATE` column is compared as it is, and a `TIMESTAMP` column as the
range of its day (`ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11'`), the same rows, which a database can
use an index on the column for ([#937](https://github.com/ottogroup/koality/issues/937)). So is a `TIMESTAMP_NS`
(e.g. a Parquet file's nanoseconds, SQL Server's `DATETIME2`), and its day is that of its text, not of its cast,
which DuckDB rounds to microseconds first, so that 23:59:59.9999995 would be the next day's
([#951](https://github.com/ottogroup/koality/issues/951)).

A column that holds its day otherwise takes a `format` ([#686](https://github.com/ottogroup/koality/issues/686)):

| `format` | The column | Its day |
|---|---|---|
| a strptime format, e.g. `"%Y%m%d"` or `"%d.%m.%Y"` | text or an integer, e.g. `20240105` or `05.01.2024` | as written |
| `epoch_s` | seconds since 1970-01-01 (a number) | as a `TIMESTAMPTZ`'s: its UTC day, or in `time_zone` |
| `epoch_ms` | milliseconds since 1970-01-01 (a number) | as a `TIMESTAMPTZ`'s: its UTC day, or in `time_zone` |

```yaml
filters:
  partition_date:
    column: order_day     # e.g. 20240105
    value: yesterday
    type: date
    format: "%Y%m%d"
```

Every check reads the day so (the fetch from a `database_accessor`, `aggregate_at_source`, the windows of rolling
checks, a `DateGapCheck`'s days, a `FreshnessCheck`'s cut), in the source's SQL where the source runs it: DuckDB's
`strptime`; BigQuery's `PARSE_DATETIME`, with `%Y`, `%y`, `%m`, `%d`, `%H`, `%M`, `%S` and `%b`, which it reads as
strptime does; Snowflake's and Redshift's format elements, with `%Y`, `%m`, `%b`, `%d`, `%H`, `%M`, `%S` and `%f` (not
`%y`: they read `69` as 2069). Another directive there is an error when the run builds its queries. A format with a
time zone (`%z`, `%Z`) isn't supported. Only the date filter (`type: date`) takes a `format`; its `value` is written as
always (e.g. `2024-01-05` or `yesterday`). The column converted can't prune a source's partitions (e.g. a BigQuery
table partitioned by an integer range of `order_day`), so the source reads all of them, and a table that requires a
partition filter needs another filter on its partition column. A FreshnessCheck can't check the date filter's own
column with a `format`, whose values aren't timestamps. A value that doesn't match the format (e.g. a `0` for an
unknown day) is an error, as a text that isn't a date without one.

```yaml
filters:
  partition_date:
    column: BQ_PARTITIONTIME
    value: yesterday-1    # 2 days ago (yesterday minus 1 day)
    type: date
```

**Important**: Only one filter with `type: date` is allowed per check. This is the filter used by rolling checks (`RollingValuesInSetCheck`, `ValueSetCheck` with `reference_days`, `DateGapCheck`, `RelCountChangeCheck`, `RelChangeCheck`, `IqrOutlierCheck`, `DriftCheck`) for their date-based calculations.

If you need to parse multiple date values, use `parse_as_date: true` for additional filters:

```yaml
filters:
  partition_date:
    column: BQ_PARTITIONTIME
    value: yesterday
    type: date              # THE date filter for rolling checks
  created_after:
    column: created_at
    value: today-7          # 7 days ago
    parse_as_date: true     # Also parses date, but isn't "the" date filter
    operator: ">="
  report_days:
    column: report_date     # A DATE (or text) column: parse_as_date doesn't cast it, as the date filter does
    value: [yesterday, today-8]  # Each value of a list is parsed
    parse_as_date: true
    operator: IN
```

### Operators

Use the `operator` property for different comparison types:

```yaml
filters:
  # Equality (default)
  status:
    column: order_status
    value: completed

  # Greater than
  revenue:
    column: total_revenue
    value: 1000
    operator: ">="

  # IN operator (list of values)
  category:
    column: category
    value: ["toys", "electronics", "clothing"]
    operator: "IN"

  # NOT IN operator
  excluded:
    column: region
    value: ["test", "staging"]
    operator: "NOT IN"

  # LIKE operator (pattern matching)
  email_domain:
    column: email
    value: "%@example.com"
    operator: "LIKE"

  # IS NULL (filter for missing values): set on the check itself; a null in the defaults is a value left for each
  # check to set. Not of an identifier filter (without a value, it only names the results) or the date filter
  not_deleted:
    column: deleted_at
    value: null           # or ~ or empty
    operator: "="         # generates: deleted_at IS NULL

  # IS NOT NULL (filter for existing values), also of an identifier filter
  has_email:
    column: email
    value: null
    operator: "!="        # generates: email IS NOT NULL
```

### Comparing a Value with a Column of Another Type

A filter's value, a [`RangeRatioCheck`](checks/range_ratio.md)'s bound and a [`ValueSetCheck`](checks/value_set.md)'s set
are compared with the column by one rule, as are the two tables' columns of a [`MatchRateCheck`](checks/matchrate.md)
and a [`RowDiffCheck`](checks/row_diff.md): a number as a number, a point in time as one, text as text, and neither
side is rounded or cut to the other's type.

| Column | Value | Compared |
|---|---|---|
| a number | `10.6` or `"10.6"` | as numbers, so 11 isn't `"10.6"`; one beyond the column's type (`"3000000000"` for an `INTEGER`) equals none |
| `DOUBLE` or `FLOAT` | `9007199254740993` | as numbers: an integer the type can't hold equals none. A number as DuckDB writes the column's value (`0.1`, the `FLOAT` `123456790`) equals it. Below 2<sup>53</sup> (a `FLOAT`: 2<sup>24</sup>) a value of more digits than the type tells is rounded to it, as DuckDB does: `"-9007199254740991.25"` is the `DOUBLE` -9007199254740991, `16777215.75` the `FLOAT` 16777216 ([#924](https://github.com/ottogroup/koality/issues/924)) |
| `BIT` | `5` or `true` | an `ERROR`: DuckDB would compare its bits with the 32 of the number (8 of a boolean). Write the bits as text, e.g. `"101"`, or cast the column |
| `UNION` | `10` by `<` etc. | an `ERROR`: DuckDB orders it by its members first, e.g. any text above any number |
| `DATE` or a timestamp | `"2024-01-01T12:00:00"` | as points in time: a day is its midnight, before its noon |
| `DATE` or a timestamp | `"2024-01-01T12:00:00+02:00"` | as points in time, the column's in DuckDB's session time zone (UTC, or the configuration's `time_zone`) |
| text | `"10"` | as text: `'10.0'` isn't `"10"`, and `'10'` is before `"9"` |
| text | `10` | as numbers by `=`, `!=`, `IN` and `NOT IN`: `'10'` and `'010'` are 10, `'10.4'` isn't, and a text that isn't a number (e.g. `'abc'`) is an `ERROR`, as DuckDB's cast is. By `<` etc. an `ERROR`; in a `ValueSetCheck`, as text |
| JSON | `10` | as numbers |
| JSON | `"10"` | by `<` etc. as numbers, by `=` etc. as JSON text (text is `'"DE"'`) |
| `VARIANT` | `10` or `"10"` | a number as a number, whatever its type; text as text. A value that has no order with it (a number with `"DE"`, text with `10`) is an `ERROR` by `<` etc. |
| `TIME` | `"2024-01-01T12:00:00"` or `"2024-01-01"` | an `ERROR`: a time has no day |

Two tables' columns of which one is a `DOUBLE` or `FLOAT` and the other an integer or `DECIMAL` are compared as that
type up to 2<sup>53</sup> (a `FLOAT`: 2<sup>24</sup>), so 0.1 is 0.1, and by all their digits from there, so a migrated
`BIGINT` ID that became a `DOUBLE` of another value differs
([#861](https://github.com/ottogroup/koality/issues/861)). A `VARIANT`'s numbers are compared so by their types, also
with a filter's value ([#878](https://github.com/ottogroup/koality/issues/878)). Text next to a `DOUBLE` is read as one.

Where it's an `ERROR`, or to compare otherwise, cast the column: with `cast` for a check's column, or in a filter's
`column`, e.g. `CAST(x AS DOUBLE)`. The rule holds for a source DuckDB reads (e.g. a DuckDB file, Postgres, MySQL or
Parquet) and for the fetched rows; a filter sent to BigQuery, Snowflake or Redshift is first applied by that
database's own rules ([#843](https://github.com/ottogroup/koality/issues/843)).

### `VARIANT` Columns

Every check reads a `VARIANT` column's numbers as it reads those of a `DOUBLE` column, whatever their types: it
calculates and orders with their values, and 1 and 1.0 are one value. DuckDB itself would round them to integers to
calculate with them, and order and tell them apart by their types. Where a check needs a number, any other value is an
`ERROR` that names the `cast`; a [`SumCheck`](checks/sum.md) and others that calculate also take `true` as 1 and text
that is a number.

A [`ConditionCheck`](checks/condition.md)'s condition and a [`ReconciliationCheck`](checks/reconciliation.md)'s
aggregate are run as on a column of the type the numbers have, which is looked up in the check's rows first (one more
query per table, which reads the column):

- **integers** are a `HUGEINT` column, so a long id isn't rounded, the square of one of 19 digits isn't out of range,
  and `chr(65 + x)` or `CAST(x + 1 AS VARCHAR) = '2'` works; **`DECIMAL`s** are a `DECIMAL` column with digits to spare,
  so 0.1 + 0.2 is 0.3 (a product with more than 38 digits or decimals, e.g. a cube of long ids, is an `ERROR`: cast it);
  **`DOUBLE`s** are a `DOUBLE` column, whose text is e.g. `2.0`, and a `FLOAT` is the `DOUBLE` of its text, 0.1 not
  0.10000000149011612 ([#857](https://github.com/ottogroup/koality/issues/857),
  [#858](https://github.com/ottogroup/koality/issues/858), [#859](https://github.com/ottogroup/koality/issues/859),
  [#861](https://github.com/ottogroup/koality/issues/861))
- **of several types** are read as the one type that holds all of them and their sum, e.g. ids and 1.5 as `DECIMAL`s,
  and 0.1 as a `FLOAT` and a `DOUBLE` as one number; text that is a number counts too. If there's none, e.g. of 19
  digits and 1e-30, calculating with a number that a `DOUBLE` would round is an `ERROR` that names the `cast`; so is one
  that isn't whole where DuckDB takes only integers, e.g. `chr(65 + x)` of 0.5, and a number that the type can't hold,
  e.g. one added since it was looked up, or a NaN next to a long id. A `//` stays a whole division, as DuckDB divides
  the integers it reads a `VARIANT` as. So a row's value depends on the other rows the check reads: the `DOUBLE` 0.1
  next to a long id is the `DECIMAL` 0.1, for which `x * 3 = 0.3` holds, but not next to `DOUBLE`s and small integers
  only, e.g. in the check of its `each` value, so those checks' results needn't add up to the table's; and integers
  next to `DOUBLE`s are `DOUBLE`s, so `format('{}', x)` of 1 is `'1.0'`
  ([#924](https://github.com/ottogroup/koality/issues/924))
- **next to other values**, e.g. text, leave those out: in conditions joined by `AND` or `OR`, a value that isn't a
  number meets no comparison with one, so that another condition can do so, e.g.
  `variant_typeof(x) <> 'VARCHAR' AND x > 4`; in an aggregate with a `FILTER` or a `CASE`. It's an `ERROR` where the
  comparison is part of another expression, e.g. `COALESCE(x > 4, FALSE)`
- **subqueries** are run as you wrote them, and so are window functions of a column with other values than numbers: cast
  the column there

`koality explain` and `koality validate --connect` read no rows, so the SQL they show or bind is that of
`DOUBLE`s. A `ReconciliationCheck` compares its aggregates' results as `DOUBLE`s, so two `SUM`s of long ids that
differ by 1 may be equal (see its [pitfalls](checks/reconciliation.md#pitfalls)). A
[`CustomSqlCheck`](checks/custom_sql.md) runs its SQL as you wrote it: cast the column there, e.g.
`SUM(CAST(x AS DOUBLE))` ([#851](https://github.com/ottogroup/koality/issues/851)).

Known limits: reading a `VARIANT`'s numbers takes time, about 1 s per check on 3 million rows, against 0.01 s for a
`DECIMAL` column, and assembling a long condition of one, e.g. of 30 comparisons, about 1 s; cast the column in your
source where that matters. `bitstring_agg(x)` of a `VARIANT` is DuckDB's Binder Error, as it needs the statistics
of a column, not of a cast one: give its smallest and largest value, e.g. `bitstring_agg(x, 1, 100)`.

### Default Filters

Filters can be defined at any level (global defaults, bundle defaults, or individual checks) and are merged with inheritance:

```yaml
defaults:
  filters:
    partition_date:
      column: DATE
      value: yesterday
      type: date

check_bundles:
  - name: orders
    defaults:
      filters:
        shop_id:
          column: shop_code
          value: "SHOP01"
    checks:
      - check_type: CountCheck
        table: orders
        check_column: "*"
        lower_threshold: 1
        # Inherits both partition_date and shop_id filters
```

### Dropping Default Filters

A check takes every filter of the defaults; `drop_filters` names those it doesn't, e.g. the date filter for a table
without its column (a dimension or lookup table). It can be set on a check or in a bundle's defaults, not in the global
defaults (as other check options, the nearest one applies, so a check's `drop_filters: []` takes them all again):

```yaml
defaults:
  filters:
    partition_date: {column: order_date, value: yesterday, type: date}
    shop_id: {column: shop_code, value: SHOP01, type: identifier}

check_bundles:
  - name: products
    defaults:
      table: products
      drop_filters: [partition_date]   # products has no order_date; shop_id still applies
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1000
        metric_name: all_shops_count
        drop_filters: [partition_date, shop_id]   # every row of products
```

A name that isn't a filter of the defaults is an error, as is a filter dropped by the bundle's defaults that set it. A
check's own filter of a dropped name is the check's alone: it isn't merged into the dropped one, so it needs its
`column` (and `type`). Without a date filter, the check's results' `DATE` is the run's day. For a `MatchRateCheck`,
`ReconciliationCheck` or `RowDiffCheck`, it drops shared filters (`filters`) from both tables; a filter of
`filters_left` or `filters_right` of a dropped name is that table's alone. `drop_filters` can be set with `-o`
as text, the names separated by commas (e.g. `-o check_bundles.products.drop_filters=partition_date,shop_id`).

### Partial Filters in Defaults

You can define partial filters in defaults (omitting `column` or `value`) and complete them at a lower level:

```yaml
defaults:
  filters:
    shop_id:
      column: shopId       # Define column once
      type: identifier     # Define type once
      # value not set - must be set per check

check_bundles:
  - name: shop1_checks
    defaults:
      table: orders
      filters:
        shop_id:
          value: SHOP001   # Set value, inherits column and type
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1

  - name: shop2_checks
    defaults:
      table: orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
        filters:
          shop_id:
            value: SHOP002   # Set value at check level
```

## Example Configuration

```yaml
name: ecommerce_dqm
variables:
  SCHEMA: main  # the tables' schema; koality run --var SCHEMA=analytics reads another (see Variables)
database_setup: |
  ATTACH 'warehouse.duckdb' AS warehouse;
database_accessor: warehouse

defaults:
  monitor_only: false
  result_table: ${SCHEMA}.dqm_results
  log_path: /var/log/dqm/failed_checks.log
  identifier_format: identifier  # Results show "shop_code=SHOP01"
  filters:
    partition_date:
      column: date
      value: yesterday
      type: date

check_bundles:
  - name: orders
    defaults:
      table: ${SCHEMA}.orders
      filters:
        shop_id:
          column: shop_code
          value: "SHOP01"
          type: identifier
    checks:
      - check_type: NullRatioCheck
        check_column: order_id
        upper_threshold: 0.0

      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 100

  - name: products
    defaults:
      table: ${SCHEMA}.products
    checks:
      - check_type: DuplicateCheck
        check_column: sku
        upper_threshold: 0.0

      - check_type: ValueSetCheck
        direction: values_in_set
        check_column: status
        value_set: ["active", "inactive", "discontinued"]
        lower_threshold: 1.0
```

## CLI Overwrites

The `--overwrites` (`-o`) option allows overriding configuration values at runtime without modifying the YAML file. This is useful for:

- Running checks for a specific date instead of "yesterday"
- Testing with different filter values
- Temporarily changing settings like `monitor_only`

### Overwrite Syntax

Overwrites use a dot-notation path to target specific values, mirroring the YAML structure:

```bash
# Override filter value (targets the "value" field by default)
koality run --config_path checks.yaml -o defaults.filters.partition_date=2023-06-15

# Override filter field (column, operator, type, etc.)
koality run --config_path checks.yaml -o defaults.filters.partition_date.column=OTHER_DATE_COL
koality run --config_path checks.yaml -o check_bundles.orders.filters.shop_id.operator="!="

# Override other defaults
koality run --config_path checks.yaml -o defaults.missing_data=warn
koality run --config_path checks.yaml -o defaults.monitor_only=true

# Multiple overwrites
koality run --config_path checks.yaml -o defaults.filters.partition_date=2023-06-15 -o check_bundles.orders.filters.shop_id=SHOP02

# A list of names, separated by commas
koality run --config_path checks.yaml -o check_bundles.orders.tags=nightly,slow --tag nightly
```

An option that is a list of names takes them separated by commas (also as YAML's list,
`-o 'check_bundles.orders.tags=[nightly, slow]'`, where a pattern such as `*_ssn` is quoted as in YAML; an empty
value is an empty list, which e.g. `tags` takes): `tags`, `drop_filters`, `check_columns`, `columns`, `join_columns`,
`compare_columns`, `forbidden` and `diagnostics.key_columns` (and the `_left`/`_right` ones of a two-table check). A
name with a comma in it is quoted in the YAML list (`'...check_columns=["total, net", id]'`); a `value_set`, of values
rather than names, can't be set with `-o`.

A filter's value that a check's filter, as merged from the defaults, takes as a list (an identifier filter with
`each: true`, or the operator `IN` or `NOT IN`) is a YAML list: `-o 'shop_id=[A, C]'`, a value with a comma quoted in
it (`'shop_id=["A,C", B]'`); one value alone is the list of it for `IN` and `NOT IN`, and a list one result over all
values for a check's `each: false`. The [variables](#variables) are substituted in the list's values, so a comma in a
variable's value is part of one. A comma outside of a list is an error there
rather than read either way, as it may separate values or be part of one
([#763](https://github.com/ottogroup/koality/issues/763)); another filter's value stays its text.

### Overwrite Levels

Overwrites can target different levels of the configuration hierarchy:

```bash
# The configuration's own settings (as text): name, database_setup, database_accessor, extension_directory, time_zone
-o database_accessor=prod_db

# Global defaults (propagates to all checks)
-o defaults.filters.partition_date=2023-06-15
-o defaults.monitor_only=true

# Bundle-level defaults (only affects that bundle's checks)
-o check_bundles.orders.filters.partition_date=2023-06-15
-o check_bundles.orders.monitor_only=true

# Check-level (only affects a specific check by index)
-o check_bundles.orders.0.table=orders_archive
-o check_bundles.orders.0.filters.partition_date=2023-06-15
```

A filter of the defaults named like one of the configuration's settings (e.g. `name`) is the filter that
`-o name=...` sets.

A bundle-level filter (`-o check_bundles.orders.shop_id=EC0601`, or `.filters.shop_id=...`) of the global or the
bundle's defaults is set in the bundle's defaults, so a check that sets its own value of it keeps that
([#805](https://github.com/ottogroup/koality/issues/805)). One that neither have (or that the bundle drops with
`drop_filters`), but some of the bundle's checks do, is set on each of those checks
([#786](https://github.com/ottogroup/koality/issues/786)). Next to a bundle `v1` of three or more checks,
`check_bundles.v1.2.shop_id` is the filter of `v1`'s check 2; if a bundle `v1.2` has a `shop_id` filter, the path
names both, which is an error: rename one of the bundles.

An overwrite changes only the level its path names, also where a YAML alias (`*name`) shares a mapping with another:
that one keeps its values, as if both were written out
([#797](https://github.com/ottogroup/koality/issues/797)).

Global overwrites apply first, then bundles', then checks', whatever their order on the command line; overwrites of
the same level apply in their order (the last of a path wins). So a bundle- or check-level overwrite of a key of a
mapping it inherits (e.g. `check_bundles.orders.diagnostics.sample_size=5`) keeps a global overwrite of another key
of it (`-o diagnostics.key_columns=id`).

### Propagation

Overwrites applied to global defaults automatically propagate to all checks through the normal default inheritance mechanism. This means:

```bash
# This single overwrite...
koality run --config_path checks.yaml -o partition_date=2023-06-15

# ...affects ALL checks that inherit the partition_date filter from defaults
```

### Preview with Print

Use the `print` command with overwrites to verify your overrides before running checks:

```bash
# Preview the resolved configuration with overwrites applied
koality print --config_path checks.yaml -o partition_date=2023-06-15 --format yaml
```