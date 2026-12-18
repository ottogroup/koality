# MySQL and MariaDB

Koality checks tables in MySQL and MariaDB through DuckDB's core
[`mysql` extension](https://duckdb.org/docs/stable/core_extensions/mysql), which attaches a database as a DuckDB
catalog. It reads them as koality's default backend does, and CI runs every check type against MySQL 8.4 and MariaDB
11.4 (the contract suite against emulated services), including writing results to them.

## Configuration

```yaml
name: orders-dqm
extensions:
  - mysql                 # installed and loaded before database_setup (`koality setup` installs it ahead of a run)
database_setup: |
  CREATE SECRET shop_db (
      TYPE mysql,
      HOST 'db.example.com',
      PORT 3306,
      DATABASE 'shop',
      USER 'koality',
      PASSWORD '${MYSQL_PASSWORD}'
  );
  SET mysql_session_time_zone = '+00:00';  -- TIMESTAMP columns in UTC (see Time zones below)
  ATTACH '' AS shop (TYPE mysql, SECRET shop_db);
database_accessor: shop   # the name the database is attached as
defaults:
  result_table: dqm_results
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: orders
    checks:
      - check_type: NullRatioCheck
        check_column: amount
        upper_threshold: 0.01
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

Pass the password as a variable, so it isn't stored in the configuration; koality masks variable values in its
messages:

```bash
koality run --config_path checks.yaml -dsv MYSQL_PASSWORD="$MYSQL_PASSWORD"
```

Instead of a secret, `ATTACH` also takes a connection string
(`ATTACH 'host=db.example.com database=shop user=koality' AS shop (TYPE mysql)`); the extension reads the
`MYSQL_PWD` environment variable for the password.

## Results

With `result_table` set, koality creates the table in the database if it doesn't exist yet and appends a row per
check. MySQL's `DOUBLE` has no infinity or NaN, so an open threshold (`lower_threshold` or `upper_threshold` not set)
is stored as `NULL`, as is a NaN value (which adaptive thresholds then leave out of the history); a missing-data row's
thresholds are `NULL` too. The user needs `SELECT` on the checked tables and, for results, `SELECT` and `INSERT` on
the result table (and `CREATE` on its database, to create the table on the first run). Koality creates its
`INSERT_TIMESTAMP` as `datetime(6)`; a table you created with a `DATETIME` without fractions drops the microseconds by
which [adaptive thresholds](../checks/index.md#adaptive-thresholds) recognize koality 1.x's rounded values: run
`ALTER TABLE ... MODIFY INSERT_TIMESTAMP datetime(6)` while koality 1.x still runs, and upgrade once 1.x has written
the rows of a window after it: rows written before keep no microseconds
([#905](https://github.com/ottogroup/koality/issues/905)). To check without writing,
leave `result_table` out and attach the database read-only: `ATTACH '' AS shop (TYPE mysql, SECRET shop_db, READ_ONLY)`.

**Don't create a table in MySQL or MariaDB with `CREATE TABLE IF NOT EXISTS` in `database_setup`:** on DuckDB 2.0.1, the
extension from `core` drops the table first if it exists, with its rows, so every run would empty it
([duckdb-mysql#393](https://github.com/duckdb/duckdb-mysql/issues/393)). Create the table outside koality instead.
It's fixed upstream ([duckdb-mysql#395](https://github.com/duckdb/duckdb-mysql/pull/395)): not yet in the `core`
build for DuckDB 2.0.1, but in the [nightly build](../configuration.md#nightly-extension-builds) (`core_nightly`), with
which the table keeps its rows.
Koality's own tables aren't affected: it creates `result_table`, `keys_table` and `schema_table` only if they don't
exist, with a plain `CREATE TABLE`.

## Time zones

MySQL and MariaDB store a `TIMESTAMP` as an instant and return it in the connection's time zone (`time_zone`, by
default the server's), and the extension reads that as a timestamp without a time zone, which koality takes as UTC. On a
server whose time zone isn't UTC, a `TIMESTAMP` is then off by its offset: e.g. on a server in `Europe/Berlin`,
`2024-01-10 12:00:00` in Berlin (11:00 UTC) is read as 12:00 UTC, and a `FreshnessCheck` or `LagCheck` on it is an hour
off. `SET mysql_session_time_zone = '+00:00';` before the `ATTACH`, as above, has the extension's connections read
in UTC ([#485](https://github.com/ottogroup/koality/issues/485)); `'UTC'` works too on a server with the time zone
tables. A `DATETIME` has no time zone and is read as it is, which koality takes as UTC too; the time zone of DuckDB's
session (`TimeZone`) changes neither. A date filter on a `TIMESTAMP` column then selects the rows of the UTC day.

## What MySQL runs

Koality reads each table once per run, with one query for all checks on it (or a query per part of the fetch
where checks of other days read other columns, see `koality explain`); the extension
pushes its filters down to MySQL, so only the rows they select leave the database. To see the statements sent to
MySQL, add `SET mysql_debug_show_queries = true;` to `database_setup`. So it does without a `database_accessor` (a
table qualified with its catalog, e.g. `src.orders`): the rows of each table its checks read are staged in DuckDB
first, with one query, and the checks run on them; a count of rows (a `CountCheck` of `*`) is still sent to MySQL as
it is. A `FreshnessCheck` or `DateGapCheck` whose rows are staged (with a filter that isn't sent to MySQL, see below)
gets a query of its own, of every day up to its, with only its date column and its filters' columns; its latest value
or rows per day are DuckDB's ([#919](https://github.com/ottogroup/koality/issues/919)). The extension takes the types
of a query it sends whole from MySQL's result, where a text column of a binary collation (e.g. `utf8mb4_bin`,
`latin1_bin`, MariaDB's `JSON`) is a `BLOB`; koality stages it as text, as a scan reads it, and applies a filter on it
with a value that isn't text (e.g. `12`, which MySQL compares as a number) in DuckDB only
([#917](https://github.com/ottogroup/koality/issues/917)). Run on the table itself, a check's query would be sent to MySQL
whole (`mysql_enable_remote_pushdown`) and computed by MySQL's rules: `'ab1'` and `'AB1'` counted as one value, text
summed as numbers ([#891](https://github.com/ottogroup/koality/issues/891)).

A filter whose text value has a backslash (e.g. a Windows path, `C:\data`) isn't sent to MySQL: the extension writes it
unescaped into the filter it pushes down, where MySQL and MariaDB read a backslash as an escape, so it would select
other rows, fail, or change the statement. DuckDB applies it to the fetched rows, and a check with it isn't computed at
the source with `aggregate_at_source` ([#701](https://github.com/ottogroup/koality/issues/701)). So is a filter on a
`FLOAT` column, which the extension compares in double precision, where the stored `0.1` isn't `0.1`
([#702](https://github.com/ottogroup/koality/issues/702),
[duckdb-mysql#394](https://github.com/duckdb/duckdb-mysql/issues/394), fixed upstream by
[duckdb-mysql#396](https://github.com/duckdb/duckdb-mysql/pull/396): not yet in the `core` build for DuckDB 2.0.1, in
the [nightly build](../configuration.md#nightly-extension-builds)); for that, koality reads the column types of each
table with a filter other than a date filter once per run (a `SELECT * ... LIMIT 0`). So is a filter on a `JSON` or
`TIME` column, which the extension reads as `VARCHAR`, a `TINYINT(1)`, which it reads as `BOOLEAN` (a stored 2 is
`true`), or a `BIT`, which it reads as `BLOB`: MySQL would compare the value as JSON (no string equals a JSON value), as
a time (`'100:00:00'` is after `'10:00:00'`) or as a number (`= true` is `= 1`). Koality looks these columns up in
`information_schema.columns` with `mysql_query` ([#898](https://github.com/ottogroup/koality/issues/898),
[#911](https://github.com/ottogroup/koality/issues/911)). So is a filter on a `DECIMAL` of more than 38 digits, which
the extension reads as `DOUBLE` and MySQL compares as the exact number
([#905](https://github.com/ottogroup/koality/issues/905)); one with a boolean value (`value: true`), which MySQL
compares as a number (`'true' = TRUE` is false), where DuckDB reads a text `'true'`, `'t'` or `'1'` as true
([#918](https://github.com/ottogroup/koality/issues/918)); and one with a text value on a number column that MySQL
converts otherwise than DuckDB (`'inf'` and `'nan'` are 0 there, a number of more than 15 digits may be rounded to a
double) or that the extension sends wrongly (`'-0.0'` as `'-0.0'::DOUBLE`, an error there); a plain number as text
(`value: "17"`) is sent ([#905](https://github.com/ottogroup/koality/issues/905)). These rules also hold without a
`database_accessor` (a table qualified with its catalog, e.g. `src.paths`) and for a DuckDB view over a MySQL table,
into whose scan DuckDB pushes a filter on the view
([#713](https://github.com/ottogroup/koality/issues/713)). The history of `adaptive_thresholds` in a MySQL
`result_table` is read so too: a check's key with a backslash isn't sent
([#737](https://github.com/ottogroup/koality/issues/737)).

A date filter on a `DATE` column is written as the column's comparison with the date (`day = DATE '2024-01-10'`), and
on a `DATETIME` or `TIMESTAMP` column as a range of it (`ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11'`,
the same rows as its day), which MySQL can use an index on the column for, also in a query sent whole without a
`database_accessor` ([#920](https://github.com/ottogroup/koality/issues/920),
[#937](https://github.com/ottogroup/koality/issues/937)). Not with a `format`, which converts the column first.

MySQL and MariaDB compare text by a collation, by default case-insensitively (e.g. MySQL's `utf8mb4_0900_ai_ci`). The
extension compares a filter's value with a binary collation, as exactly as DuckDB, but would count distinct values by
the column's: `'ok'` and `'OK'` as one value (in MariaDB, `'ok '` too). So with `aggregate_at_source`, koality doesn't
compute a check counting distinct values (`DuplicateCheck`, `DistinctRatioCheck`, a distinct `CountCheck`, a
`ValueSetCheck` with `reference_days`) at the source; their rows are fetched, and the values are DuckDB's
([#476](https://github.com/ottogroup/koality/issues/476)). A `ReconciliationCheck`'s side in MySQL (`left_accessor` or
`right_accessor`) is DuckDB's too, e.g. its `COUNT(DISTINCT status)`, with or without `mysql_enable_remote_pushdown`:
koality stages its query in DuckDB's own catalog, which computes it on the extension's scan
([#966](https://github.com/ottogroup/koality/issues/966)).
