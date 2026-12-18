# Amazon Redshift

!!! warning "Not tested against Redshift"

    There's no Redshift emulator and the project has no AWS account, so neither CI nor the maintainers have run koality
    against Redshift. Its tests check the SQL koality builds, and run it in DuckDB standing in for Redshift. Opt-in live
    tests exist (`tests/live_redshift/`, see
    [CONTRIBUTING](https://github.com/ottogroup/koality/blob/main/CONTRIBUTING.md)); if you run them, or use koality
    with Redshift, please report what you find in [issue #567](https://github.com/ottogroup/koality/issues/567).

Koality reads Redshift Serverless workgroups and provisioned clusters through AWS's DuckDB
[`redshift` extension](https://duckdb.org/docs/2.0/extensions/thirdparty_extensions/aws/redshift/overview), which
connects through the Amazon Redshift ODBC driver it bundles, with IAM credentials only.

## What the extension does, and what koality does instead

Unlike Athena's extension, `redshift` doesn't attach a catalog: `ATTACH '' AS rs (TYPE redshift, ...)` creates a
handle, a reference such as `rs.public.orders` is refused, and SQL reaches Redshift only through
`redshift_query('rs', sql)`, in Redshift's SQL. DuckDB's `postgres` extension isn't an alternative: it targets
PostgreSQL ([duckdb-postgres#181](https://github.com/duckdb/duckdb-postgres/issues/181)).

So koality has a Redshift backend, picked for a handle the extension attached: it sends every query to Redshift
through `redshift_query`. Only the columns and rows the checks need are fetched, a `FreshnessCheck`'s latest value and
a `DateGapCheck`'s rows per day are computed in Redshift, a `result_table` and `keys_table` are written (and read back
for adaptive thresholds) in Redshift, `koality validate --connect` binds its queries with Redshift's `EXPLAIN`, and a
`SchemaCheck` reads the columns from `SVV_ALL_COLUMNS`. Each statement commits on its own.

`aggregate_at_source` computes nothing in Redshift: the checks' rows are fetched, as without it. Redshift's `AVG` keeps
a `DECIMAL`'s scale and an integer's type (the average of 1 and 2 is 1), so koality's aggregates would give other values
there rather than fail. For the same reason, a `ReconciliationCheck` or `RowDiffCheck` side in Redshift
(`left_accessor`/`right_accessor`) fetches the rows its filters select and is computed in DuckDB: a
`ReconciliationCheck`'s side only the columns its aggregate references (or its `columns_left`/`columns_right`), all of
them if those can't be told, e.g. of a subquery ([#968](https://github.com/ottogroup/koality/issues/968)).

## Setup

1. **The extension** comes from AWS's repository, `aws.amazon.com`: declare it in `extensions` (below), and
   `koality setup` (or `koality extensions install redshift@aws.amazon.com`) installs it ahead of a run. The ODBC
   driver it bundles is installed on the first `ATTACH`.
2. **Credentials:** IAM only, no user and password. `CREDENTIAL_PROVIDER 'aws_default_chain'` reads the environment,
   `~/.aws` (e.g. after `aws sso login`) and instance or task roles; `CREDENTIAL_PROVIDER 'profile', PROFILE '...'`
   a named profile; `SECRET` a DuckDB `aws` secret. The IAM permissions the identity needs are in AWS's
   [authentication and IAM permissions](https://docs.aws.amazon.com/redshift/latest/mgmt/duckdb-redshift-authentication.html);
   in Redshift, it needs `SELECT` on the checked tables.
3. **The handle** in `database_setup`. A Serverless workgroup:

   ```sql
   ATTACH '' AS rs (TYPE redshift, REGION 'eu-central-1', WORKGROUP 'analytics', ACCOUNT_ID '123456789012',
       DATABASE 'dev', CREDENTIAL_PROVIDER 'aws_default_chain');
   ```

   A provisioned cluster: `CLUSTER 'my-cluster'` instead of `WORKGROUP` and `ACCOUNT_ID`. The extension refuses
   `READ_ONLY`: to check without writing, give the identity only `SELECT` grants, and leave out `result_table` and
   `keys_table` or keep them in another attached database with
   [`result_accessor`](../results.md#results-in-another-database).

## Configuration

```yaml
name: orders-dqm
extensions:
  - name: redshift
    repository: aws.amazon.com
database_setup: |
  ATTACH '' AS rs (TYPE redshift, REGION 'eu-central-1', WORKGROUP 'analytics', ACCOUNT_ID '123456789012',
      DATABASE 'dev', CREDENTIAL_PROVIDER 'aws_default_chain');
database_accessor: rs
defaults:
  result_table: dq.results    # in Redshift; the user needs INSERT on it, or CREATE in schema dq to create it
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: sales.orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
      - check_type: NullRatioCheck
        check_column: customer_id
        upper_threshold: 0.01
```

## Names, SQL and types

- **Tables** are written as Redshift names them: `table`, `schema.table` or `database.schema.table` (another database
  of the warehouse, or e.g. `awsdatacatalog."glue_db"."table"`), resolved in the handle's `DATABASE` and search path,
  without the handle's name (`rs.sales.orders` would be a database `rs`). Redshift folds names to lower case, quoted
  ones too unless `enable_case_sensitive_identifier` is on. A missing table is reported as `table_exists`, as for
  other databases. A `SchemaCheck` (and `koality validate --connect`, for the diagnostics' key columns) looks a table
  without a schema up in the current schema only (the first schema of the search path that exists), so write
  `schema.table` for one elsewhere on it.
- **Columns** likewise. A column named like a Redshift reserved word (e.g. `open`, `timestamp`) is quoted. Struct
  fields (`info.shop`) are DuckDB's syntax: on a `SUPER` column, Redshift's path of the same spelling returns JSON
  (e.g. `"x"` with its quotes), so check such a field in a view that extracts it as text.
- **A `?`** in SQL is a parameter marker to the extension's driver, also inside a string literal. So koality writes a
  `?` (and a backslash, which Redshift reads as an escape) in a filter value as `CHR(63)` (`CHR(92)`), e.g.
  `('a' || CHR(63) || 'b')`, and refuses a query with a `?` elsewhere, such as in a column's name.
- **Text comparisons:** Redshift ignores trailing blanks when it compares text, and a database or column can be
  `CASE_INSENSITIVE`. So a filter on a text value that could select fewer rows in Redshift than in DuckDB (`!=`,
  `NOT IN`, a range) is applied in DuckDB only, on the rows fetched without it; DuckDB filters all fetched rows again
  exactly, as for SQL Server. So is a filter on an expression with a division (`id / 2`), as Redshift divides integers
  without a fraction, or an array's element (`items[1]`), whose first is the 0th in Redshift, or a text with a
  backslash, an escape in Redshift (`'\\d'` is `\d` there, `\\d` in DuckDB; also an `E'...'` text) but not in
  `$$...$$` ([#949](https://github.com/ottogroup/koality/issues/949)).
- **`LIKE`** escapes with a backslash in Redshift, but not in DuckDB, where the checks run, so a backslash in a `LIKE`
  filter's pattern is doubled.
- **Casts:** a `FreshnessCheck` with [`cast`](../configuration.md#reading-columns-as-another-type) reads its latest
  value with Redshift's `TRY_CAST` of its trimmed text, a blank one as NULL (DuckDB's type names as Redshift's, e.g.
  `DOUBLE PRECISION` for `DOUBLE`), which may read some text otherwise than DuckDB's.
- **Days:** the extension sets each session's time zone to UTC, so a `TIMESTAMPTZ` column's day (`CAST(... AS DATE)`)
  is its UTC day in Redshift as in DuckDB.
- **Types** a `SchemaCheck` compares are `SVV_ALL_COLUMNS.data_type`'s: `integer`, `bigint`, `numeric`,
  `character varying`, `date`, `timestamp without time zone`, `super`, ... The rows koality fetches arrive with the
  extension's [type mapping](https://docs.aws.amazon.com/redshift/latest/mgmt/duckdb-redshift-data-types.html) (e.g.
  `SUPER` as JSON text, `REAL` with 8 significant digits); a column of a type it can't read (`GEOMETRY`, a qualified
  `INTERVAL`) fails the fetch of the checks that read it, so cast it in a view.
- **Results:** `result_table` and `keys_table` are created with `VARCHAR(65535)` text columns (a plain `VARCHAR` holds
  only 256 bytes) and `DOUBLE PRECISION` values; an open threshold is written as `Infinity`.
- **Cancelling:** a statement can't be cancelled from DuckDB: after Ctrl-C (or an interrupted run) it keeps running in
  Redshift until it completes.
