# Snowflake

!!! warning "Not tested against Snowflake"

    There's no Snowflake emulator and the project has no Snowflake account, so neither CI nor the maintainers have run
    koality against Snowflake. Its tests check the SQL koality builds, and run it in DuckDB standing in for Snowflake.
    Opt-in live tests exist (`tests/live_snowflake/`, see
    [CONTRIBUTING](https://github.com/ottogroup/koality/blob/main/CONTRIBUTING.md)); if you run them, or use koality
    with Snowflake, please report what you find in [issue #448](https://github.com/ottogroup/koality/issues/448).

Koality reads Snowflake through the community [`snowflake` extension](https://duckdb.org/community_extensions/extensions/snowflake)
(by iqea-ai), which talks to Snowflake through the Arrow ADBC Snowflake driver.

## What the extension does, and what koality does instead

The extension attaches a Snowflake database as a DuckDB catalog (`ATTACH '' AS sf (TYPE snowflake, ...)`) and has a
passthrough, `snowflake_query(sql, secret)`, that runs SQL in Snowflake as written. The attached catalog:

- is **read-only**: `ATTACH` requires `READ_ONLY`, and it refuses `CREATE TABLE` and `INSERT`;
- **fetches a whole table** for a query on it, filtering in DuckDB, unless it's attached with `enable_pushdown true`;
  even then, only comparisons, `IN` and `IS [NOT] NULL` reach Snowflake, and `LIMIT` and aggregates never do.

So koality has a Snowflake backend, picked for a database the extension attached: it sends every query to Snowflake
through `snowflake_query`, in Snowflake's SQL. Only the columns and rows the checks need are fetched,
`aggregate_at_source` computes the values in Snowflake, a `result_table` and `keys_table` are written (and read back for
adaptive thresholds) in Snowflake, `koality validate --connect` binds its queries with Snowflake's `EXPLAIN`, and a
`SchemaCheck` reads the columns from the database's `INFORMATION_SCHEMA`. `snowflake_query` takes a secret's name, so
koality needs the database attached with a secret (`SECRET`), not a connection string.

## Setup

1. **The extension:** list it in `extensions` (below); `koality setup` or
   `koality extensions install snowflake@community` installs it ahead of a run, e.g. in a Docker image.
2. **The ADBC Snowflake driver:** the extension doesn't bundle it, and koality can't install it. Install it with
   [dbc](https://docs.columnar.tech/dbc/) (`dbc install snowflake`), or with the extension's
   [installer script](https://github.com/iqea-ai/duckdb-snowflake#adbc-driver-setup), which puts
   `libadbc_driver_snowflake.so` into DuckDB's extension directory (`~/.duckdb/extensions/<DuckDB version>/<platform>/`);
   `SNOWFLAKE_ADBC_DRIVER_PATH` points the extension at a driver elsewhere. The ADBC Driver Foundry ships no driver
   for Intel Macs or Windows on ARM: there, build it from [source](https://github.com/adbc-drivers/snowflake). Without
   the driver, `ATTACH` fails with "ADBC Snowflake driver (libadbc_driver_snowflake.so) not found" and the places it
   looked.
3. **A secret and the attachment** in `database_setup`: a secret of type `snowflake` with the account identifier, the
   user and its credentials, and the database and warehouse, then the database attached with that secret. Pass the
   password or the key's passphrase as a [database setup variable](../configuration.md#database-setup-variables)
   rather than writing it into the file. Key pair authentication:

   ```sql
   CREATE SECRET koality_snowflake (
       TYPE snowflake,
       ACCOUNT 'myorg-myaccount',
       USER 'KOALITY',
       AUTH_TYPE 'key_pair',
       PRIVATE_KEY_FILE '/secrets/snowflake_key.p8',
       PRIVATE_KEY_PASSWORD '${SNOWFLAKE_KEY_PASSWORD}',
       DATABASE 'ANALYTICS',
       WAREHOUSE 'DQ_WH',
       SCHEMA 'SALES'           -- optional: where a table without a schema is looked up
   );
   ATTACH '' AS sf (TYPE snowflake, SECRET koality_snowflake, READ_ONLY);
   ```

   With a password, `PASSWORD '${SNOWFLAKE_PASSWORD}'` instead of the three key lines. The extension's
   [authentication docs](https://github.com/iqea-ai/duckdb-snowflake/blob/main/docs/AUTHENTICATION.md) cover OAuth,
   external browser SSO and Okta.

## Configuration

```yaml
name: orders-dqm
extensions:
  - name: snowflake
    repository: community
database_setup: |
  CREATE SECRET koality_snowflake (TYPE snowflake, ACCOUNT 'myorg-myaccount', USER 'KOALITY',
      PASSWORD '${SNOWFLAKE_PASSWORD}', DATABASE 'ANALYTICS', WAREHOUSE 'DQ_WH');
  ATTACH '' AS sf (TYPE snowflake, SECRET koality_snowflake, READ_ONLY);
database_accessor: sf
defaults:
  result_table: DQ.RESULTS    # in Snowflake; the user needs INSERT on it, or CREATE TABLE in DQ to create it
  aggregate_at_source: true
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: SALES.ORDERS
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
      - check_type: NullRatioCheck
        check_column: customer_id
        upper_threshold: 0.01
```

```bash
koality run --config_path checks.yaml -dsv SNOWFLAKE_PASSWORD="$SNOWFLAKE_PASSWORD"
```

The `READ_ONLY` attachment doesn't stop koality from writing `result_table`: it writes through `snowflake_query`, so
the user's role decides. For a role that may only read, keep `result_table` and `keys_table` in another attached
database (e.g. a DuckDB file) with [`result_accessor`](../results.md#results-in-another-database).

## Names, SQL and types

- **Tables** are written as Snowflake names them: `table`, `schema.table` or `database.schema.table`, resolved in the
  secret's database (and schema), without the attachment's name (`sf.SALES.ORDERS` would be a database `SF`).
  Snowflake upper-cases a plain name; a double-quoted part (`SALES."Orders"`) keeps its case. A missing table is
  reported as `table_exists`, as for other databases.
- **Columns** likewise: `customer_id` is `CUSTOMER_ID` in Snowflake. A column named like a Snowflake reserved keyword
  (e.g. `order`) is quoted upper-cased (`"ORDER"`); a quoted one (`'"order"'`) keeps its case, also in an expression
  (`CAST("MyCol" AS DOUBLE)`), unless the table has it in another case only (a column `ORDER` created unquoted), as
  DuckDB reads names ignoring case: then it's fetched as stored
  ([#972](https://github.com/ottogroup/koality/issues/972)). Struct fields
  (`info.shop`) are DuckDB's syntax, not Snowflake's for a `VARIANT` path (`info:shop`), so they can't be checked.
- **Regular expressions** of a `RegexMatchCheck` computed with `aggregate_at_source` run in Snowflake
  (`REGEXP_INSTR`, POSIX with Perl's `\d`, `\s` and `\w`), not DuckDB's RE2, so a pattern using syntax only RE2 has
  (e.g. the `(?i)` flag) can match differently. Without `aggregate_at_source`, the rows are fetched and the pattern
  runs in DuckDB. Only a text column's pattern runs in Snowflake, which would also match a date's or number's text in
  the session's output format; another column's (or an expression's) rows are fetched, so it's the error it is in
  DuckDB, which names `cast: VARCHAR` ([#615](https://github.com/ottogroup/koality/issues/615)).
- **Collations:** a column with a collation (e.g. `COLLATE 'en-ci'`, also one set by its table's, schema's, database's
  or account's `DEFAULT_DDL_COLLATION` when it was added) compares, sorts and counts its text by it in Snowflake, e.g.
  `'ok'` and `'OK'` as one value, where DuckDB compares exactly
  ([collations](https://docs.snowflake.com/en/sql-reference/collation)). koality reads the collations from `DESCRIBE
  TABLE`, whose type has them (`VARCHAR(16777216) COLLATE 'en-ci'`), with the column types it needs anyway: one query
  per table and run, when a query needs them (e.g. for a date or text filter). `INFORMATION_SCHEMA.COLUMNS` doesn't tell
  them (its `COLLATION_NAME` is "Not applicable for Snowflake"). Every collation but `utf8` (also `bin`) counts: `en`
  too sorts by its locale, `upper` or `rtrim` compare otherwise. With `aggregate_at_source`, on a table with such a
  column, a check with a text filter on it, a `ValueSetCheck` with text values, a `RangeRatioCheck` with a text bound or
  a check counting distinct values is computed in DuckDB on the fetched rows, as are an identifier filter's `each`
  values of such a column and a `FreshnessCheck`'s latest value or `DateGapCheck`'s rows per day with such a filter; a
  `RegexMatchCheck` computed there matches the text without its collation (`COLLATE(column, '')`), which Snowflake's
  regular expressions don't take. So too where `DESCRIBE TABLE` fails: the types then come from `INFORMATION_SCHEMA`
  ([#508](https://github.com/ottogroup/koality/issues/508), [#963](https://github.com/ottogroup/koality/issues/963); not
  verified against Snowflake yet). A filter with `!=`, `NOT IN`, `NOT LIKE`, `<`, `<=`, `>` or `>=` and a text value,
  which would select fewer rows under such a collation (`!= 'ok'` drops `'OK'`), isn't sent to Snowflake on a text
  column (or one whose type koality can't look up): DuckDB applies it to the fetched rows, with or without
  `aggregate_at_source` ([#756](https://github.com/ottogroup/koality/issues/756)). A `ReconciliationCheck`'s side in
  Snowflake whose aggregate reads a collated column (e.g. `COUNT(DISTINCT status)`), or any column where the
  collations can't be read, is computed in DuckDB on its fetched rows, if DuckDB runs its SQL as written; one of other
  columns (e.g. `SUM(amount)`) still in Snowflake ([#966](https://github.com/ottogroup/koality/issues/966), see
  [ReconciliationCheck](../checks/reconciliation.md)).
- **The day of a `TIMESTAMP_LTZ` or `TIMESTAMP_TZ` column** is its day in koality's DuckDB session, where the checks
  run: the UTC day, unless `database_setup` sets another `TimeZone`, by its IANA name (e.g. `Europe/Berlin`), as
  Snowflake takes it ([#574](https://github.com/ottogroup/koality/issues/574)). Snowflake itself would take it in its
  session's `TIMEZONE` (by default `America/Los_Angeles`) or the value's own offset, so koality looks up the table's
  column types with `DESCRIBE TABLE` (or in `INFORMATION_SCHEMA` where that fails; one query per table and run) and
  filters such a column by `CAST(CONVERT_TIMEZONE('UTC', column) AS DATE)`, others, e.g. a `DATE` or `TIMESTAMP_NTZ`, by
  `CAST(column AS DATE)`. Two cases keep Snowflake's day, with a warning in the log: an expression of such a column as
  the date filter's column (e.g. `CAST(ts AS DATE)`: filter on `ts` itself), and a table whose types can't be looked up,
  e.g. one without its schema that isn't in the session's current one: write it as `SCHEMA.TABLE`.
- **Text timestamps** a [FreshnessCheck](../checks/freshness.md) reads with `cast: TIMESTAMPTZ` are read by their
  offset (`+02:00`, `-0500`, `Z`), or without one as UTC (in the time zone of koality's DuckDB session if
  `database_setup` sets another), not in the Snowflake session's `TIMEZONE`
  ([#830](https://github.com/ottogroup/koality/issues/830)).
- **Composite keys** of a `DuplicateCheck` aren't counted in Snowflake with `aggregate_at_source`, but on fetched
  rows: Snowflake's text of a value drops digits (e.g. a timestamp's beyond milliseconds), and a hash may collide
  ([#753](https://github.com/ottogroup/koality/issues/753)).
- **Shares and averages** computed with `aggregate_at_source` are of `DOUBLE`s (`CAST(1 AS DOUBLE)`), as a number
  like `1e0` is a fixed-point `NUMBER` in Snowflake, whose division and average have 6 decimals
  ([#752](https://github.com/ottogroup/koality/issues/752)).
- **Filters on an expression** with a division (`clicks / 3`, to 6 decimals in Snowflake) or an array's element by an
  index (`items[1]`, whose first is the 0th in Snowflake; not a list like `['DE', 'AT']`) are applied in DuckDB only,
  on the rows fetched without them, and a check with one isn't computed in Snowflake
  ([#860](https://github.com/ottogroup/koality/issues/860)). Nor is a check of such an expression, with
  `aggregate_at_source` too: DuckDB computes it on its fetched rows, which costs reading them
  ([#883](https://github.com/ottogroup/koality/issues/883)); a `FreshnessCheck` of one reads its rows up to its day,
  not their maximum ([#912](https://github.com/ottogroup/koality/issues/912)).
- **Texts** in SQL koality sends to Snowflake (a check's column, a filter's, a `ReconciliationCheck`'s aggregate) are
  read as Snowflake reads them, a backslash escaping a quote (`'it\'s'`): `payload['it\'s']` is a key, computed there
  ([#932](https://github.com/ottogroup/koality/issues/932)). DuckDB, which computes such SQL on fetched rows, reads a
  backslash as itself (`'\\d'` is `\d` in Snowflake, `\\d` in DuckDB), so a check of an expression with a text with a
  backslash isn't computed in Snowflake, with `aggregate_at_source` too, and a filter on one is applied in DuckDB only
  ([#938](https://github.com/ottogroup/koality/issues/938)); but `$$\d$$`, read as written by both.
- **Types** a `SchemaCheck` compares are `INFORMATION_SCHEMA.COLUMNS.DATA_TYPE`'s, without precision or length:
  `NUMBER`, `FLOAT`, `TEXT`, `BOOLEAN`, `DATE`, `TIMESTAMP_NTZ`, `VARIANT`, ... The rows koality fetches arrive in
  DuckDB with the extension's types (e.g. `NUMBER` as `DECIMAL(38,0)`, `VARIANT` as `JSON`).
- **Cost:** Snowflake bills the warehouse's running time, not bytes, so `koality explain --connect` shows no plan or
  estimate for it. A query resumes a suspended warehouse, and the extension runs a one-row probe of each `SELECT` before
  it to learn its columns (a write runs once, when `snowflake_query` is bound).
