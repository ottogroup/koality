# SQL Server

Koality checks tables in Microsoft SQL Server through the community
[`mssql` extension](https://duckdb.org/community_extensions/extensions/mssql), which attaches a database as a DuckDB
catalog. It reads them as koality's default backend does, and CI runs every check type against SQL Server 2022 (the
contract suite against emulated services), including writing results and failing keys to it. Azure SQL Database,
which the extension attaches too, isn't tested.

## Configuration

```yaml
name: orders-dqm
extensions:
  - name: mssql           # installed and loaded before database_setup (`koality setup` installs it ahead of a run)
    repository: community
database_setup: |
  CREATE SECRET shop_db (
      TYPE mssql,
      HOST 'db.example.com',
      PORT 1433,
      DATABASE 'shop',
      USER 'koality',
      PASSWORD '${MSSQL_PASSWORD}'
  );
  ATTACH '' AS shop (TYPE mssql, SECRET shop_db);
database_accessor: shop   # the name the database is attached as
defaults:
  result_table: dqm.results
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: sales.orders # schema.table; a table in the `dbo` schema can be named without it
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
koality validate --config_path checks.yaml --connect -dsv MSSQL_PASSWORD="$MSSQL_PASSWORD"
koality run --config_path checks.yaml -dsv MSSQL_PASSWORD="$MSSQL_PASSWORD"
```

Instead of a secret, `ATTACH` also takes an ADO.NET connection string
(`ATTACH 'Server=db.example.com,1433;Database=shop;User Id=koality;Password=${MSSQL_PASSWORD}' AS shop (TYPE mssql)`).
The connection is encrypted by default; a server with a self-signed certificate needs `TrustServerCertificate=yes` in
the connection string. See the extension's documentation for its other options, e.g. Azure AD authentication.

## Results

With `result_table` set, koality creates the table if it doesn't exist yet (on the first run) and appends a row per
check. The table name is relative to `database_accessor`, as the checks' tables are; its schema (`dqm` above) must
exist, and without one the table is created in `dbo`. SQL Server's `FLOAT` has no infinity or NaN, so an open
threshold (`lower_threshold` or `upper_threshold` not set) is stored as `NULL`, as is a NaN value (which adaptive
thresholds then leave out of the history); a missing-data row's thresholds are `NULL` too. The user needs `SELECT` on
the checked tables and, for results, `SELECT` and `INSERT` on the result table (and, to create the table on the first
run, `CREATE TABLE` in the database and `ALTER` on its schema). To check without writing, leave `result_table` out and
attach the database read-only: `ATTACH '' AS shop (TYPE mssql, SECRET shop_db, READ_ONLY)`.

A connection SQL Server closed while the checks ran (e.g. an idle timeout, or a restart of the server) isn't opened
again by the extension for the write: the run logs `Could not persist ... Not connected` and its results aren't
written, where the `postgres` and `mysql` extensions reconnect. Run the checks again
([#905](https://github.com/ottogroup/koality/issues/905)).

## Column types

By default the extension gives a `VARCHAR(n)` or `NVARCHAR(n)` column the type `MSSQL_VARCHAR(n)` or
`MSSQL_NVARCHAR(n)`, an alias of `VARCHAR` that koality takes for text, e.g. in a `FreshnessCheck` on a text column and
in `koality init` ([#477](https://github.com/ottogroup/koality/issues/477)). `SET mssql_catalog_native_types = false;`
before the `ATTACH` makes them plain `VARCHAR`. A `SchemaCheck` compares the types DuckDB gives the columns: e.g.
`MSSQL_VARCHAR(30)` (`VARCHAR` with that setting, and for a `VARCHAR(MAX)` anyway), `INTEGER`, `DECIMAL(18,3)`,
`TIMESTAMP_NS` for a `DATETIME2` and `BOOLEAN` for a `BIT`. The contract suite runs with the extension's own types.

The extension reads a `text`, `ntext`, `xml` or `sql_variant` column as `VARCHAR`, which SQL Server can't compare with
a value (`The data types text and varchar(max) are incompatible`). A filter on such a column is applied in DuckDB only,
and a check with it isn't computed at the source; koality looks these columns up in `INFORMATION_SCHEMA.COLUMNS` with
`mssql_scan` ([#902](https://github.com/ottogroup/koality/issues/902)).

**A `datetime2` after 2262 is read as NULL.** The extension reads a `datetime2` of 7 digits (the default) as
`TIMESTAMP_NS`, which ends on 2262-04-11, and a later value, e.g. the `9999-12-31 23:59:59.9999999` that marks a row
valid until further notice, as NULL, without an error: a `NullRatioCheck` counts it as NULL, a filter on it selects it
in SQL Server but not in DuckDB, and a `MaxCheck` or `FreshnessCheck` misses it; koality can't tell it from a NULL
stored. Read such a column through a view in SQL Server that casts it to `datetime2(6)` (read as `TIMESTAMP`, up to
9999), e.g.
`CREATE VIEW dbo.contracts_v AS SELECT ..., CAST(valid_to AS datetime2(6)) AS valid_to FROM dbo.contracts`, and check
the view ([#907](https://github.com/ottogroup/koality/issues/907)).

## What SQL Server runs

Koality reads each table once per run, with one query for all checks on it (or a query per part of the fetch
where checks of other days read other columns, see `koality explain`), and with
`aggregate_at_source` it asks for the checks' values instead. Koality writes these queries in DuckDB's SQL, not
T-SQL: the extension pushes their filters down to SQL Server, so only the rows they select leave the database, and
sends a query it can translate as a whole (e.g. a plain count) as one T-SQL statement. `koality explain --connect`
shows each query's plan: a `Mssql Scan` with the T-SQL sent, or a `Mssql Catalog Scan` of the filtered rows. So it
does without a `database_accessor` (a table qualified with its catalog, e.g. `src.orders`): the rows of each table its
checks read are staged in DuckDB first, with one query, and the checks run on them; a count of rows (a `CountCheck` of
`*`) is still sent as one T-SQL statement. Run on the table itself, a check's query would be sent to SQL Server whole
and count distinct values by the collation (`'ab1'` and `'AB1'` as one,
[#891](https://github.com/ottogroup/koality/issues/891)), and one that reads the table in a CTE twice (a
`RelChangeCheck`'s day and days before) would lose its filters other than the date and text filters: the extension
doesn't apply a filter in such a CTE ([#901](https://github.com/ottogroup/koality/issues/901)).

SQL Server compares text by the column's collation, by default case-insensitive and ignoring trailing spaces (e.g.
`SQL_Latin1_General_CP1_CI_AS`), where DuckDB compares exactly. Without `aggregate_at_source` that doesn't change a
check's value: the rows a filter fetches are filtered again in DuckDB, where the checks run (but for a
`FreshnessCheck`'s latest value and a `DateGapCheck`'s rows per day, see below). A value computed at the source would follow the collation: a filter on `'ok'`
would also count the rows with `'OK'` and `'ok '`, and a `DuplicateCheck` would count them as one value. So with
`aggregate_at_source`, koality doesn't compute a check at SQL Server that has a filter on a text value (a date filter
is fine), compares text with a `ValueSetCheck`'s values or a `RangeRatioCheck`'s bounds or counts distinct values;
their rows are fetched, and the values are DuckDB's ([#476](https://github.com/ottogroup/koality/issues/476)), also
for a table qualified into an attached SQL Server from another `database_accessor`, or under a DuckDB view
([#715](https://github.com/ottogroup/koality/issues/715)). A
`ReconciliationCheck`'s or `RowDiffCheck`'s side in SQL Server (`left_accessor` or `right_accessor`) is read there:
its aggregate, or its rows' compared columns. With a filter on a text value, its rows are fetched instead (the
columns it reads: a `ReconciliationCheck`'s `columns_left` or `columns_right`, or those its aggregate references), and
DuckDB filters them again and computes it ([#528](https://github.com/ottogroup/koality/issues/528)). An aggregate
that counts distinct text or compares it with a value (e.g. `COUNT(DISTINCT status)`, `COUNT_IF(status = 'ok')`) is
DuckDB's, also without such a filter: koality stages the side's query in its own catalog, and the extension sends
SQL Server only its filters ([#531](https://github.com/ottogroup/koality/issues/531)). A
`FreshnessCheck`'s latest value or a `DateGapCheck`'s rows per day is computed at the source too, with or without
`aggregate_at_source`, except with a filter on a text value: then the rows that filter selects in SQL Server (only
the columns the check reads) are fetched, and the latest value or the rows per day are computed in DuckDB, which
filters them again ([#506](https://github.com/ottogroup/koality/issues/506)). For a
`FreshnessCheck`, those are the rows of every day up to the checked one. Of the filters on a text value, only `=`,
`IN` and `LIKE` stay in the query of the rows a check reads, which the extension may push down to SQL Server, as they
select there DuckDB's rows and maybe more. A `!=`, `NOT IN`, `NOT LIKE` or a range (`<`, `>=`, ...) would drop rows
there that DuckDB keeps (`'OK'` for `!= 'ok'`), so it's applied in DuckDB only, and more rows are fetched
([#526](https://github.com/ottogroup/koality/issues/526)). Koality tells a text value by the filter's value, not the
column's type: a quoted date (`value: "2024-12-01"`) or number, and a `parse_as_date` filter's date, are text too. A
range with an unquoted date (`value: 2024-12-01`) or number is sent.
