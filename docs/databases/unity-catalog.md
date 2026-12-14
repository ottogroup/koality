# Databricks and Unity Catalog

Koality checks Delta tables in a Unity Catalog, on Databricks or [Unity Catalog OSS](https://www.unitycatalog.io/),
through DuckDB's core [`unity_catalog` extension](https://duckdb.org/docs/current/core_extensions/unity_catalog),
which attaches a catalog as a DuckDB database and reads (and writes) its tables' Delta files with the `delta`
extension. It uses koality's default backend. CI runs every check type against Unity Catalog OSS 0.7.0 (the contract
suite against emulated services), including writing results to it; Databricks itself isn't tested
([#449](https://github.com/ottogroup/koality/issues/449)).

What only Databricks' engine serves (views, materialized views, streaming tables, row filters and column masks, tables
that aren't Delta or are federated, workspaces that vend no credentials to other engines) is read
[through a SQL warehouse](#through-a-sql-warehouse) instead.

| | Delta files (`unity_catalog`) | SQL warehouse (`databricks`) |
|---|---|---|
| Reads | the tables' Delta files, with credentials Unity Catalog vends | query results from a SQL warehouse |
| Can read | Delta tables | anything the warehouse serves: views, masked or filtered tables, other formats |
| Costs | storage reads | the warehouse's running time (it starts on the first query) |
| Tested | CI, against Unity Catalog OSS | not tested against Databricks: opt-in live tests exist, never run |

## Configuration

```yaml
name: orders-dqm
extensions:               # installed and loaded before database_setup (`koality setup` installs them ahead of a run)
  - unity_catalog
  - delta
database_setup: |
  CREATE SECRET databricks (
      TYPE unity_catalog,
      TOKEN '${DATABRICKS_TOKEN}',
      ENDPOINT 'https://my-workspace.cloud.databricks.com',
      AWS_REGION 'eu-central-1'
  );
  ATTACH 'main' AS uc (TYPE unity_catalog, SECRET databricks, DEFAULT_SCHEMA 'sales');
database_accessor: uc     # the name the catalog is attached as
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
      table: orders       # in DEFAULT_SCHEMA; a table in another schema is named schema.table
    checks:
      - check_type: NullRatioCheck
        check_column: amount
        upper_threshold: 0.01
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

Pass the token as a variable, so it isn't stored in the configuration; koality masks variable values in its messages:

```bash
koality validate --config_path checks.yaml --connect -dsv DATABRICKS_TOKEN="$DATABRICKS_TOKEN"
koality run --config_path checks.yaml -dsv DATABRICKS_TOKEN="$DATABRICKS_TOKEN"
```

## Secrets

Two kinds of credentials are involved: the catalog's and the storage's.

- **The catalog:** a secret of type `unity_catalog` with the catalog's REST endpoint (`ENDPOINT`; on Databricks, the
  workspace URL) and a token (`TOKEN`; on Databricks, a personal access token). The token is required even where it
  isn't used, as by a Unity Catalog OSS server without authorization. `AWS_REGION` is the region of the S3 bucket
  holding the tables, used when the vended credentials (below) name none. An unnamed secret is used by every
  `ATTACH ... (TYPE unity_catalog)`; a named one is passed as `SECRET name`.
- **The storage:** for each table it reads or writes, the extension asks Unity Catalog for temporary credentials to
  the table's location (credential vending) and creates a DuckDB secret from them for that location, for S3, GCS or
  Azure (Azure also needs the `azure` extension). So usually no storage secret is needed. Create one of your own
  (`TYPE s3`, `gcs` or `azure`, see [AWS](aws.md#credentials)) when the catalog vends no credentials for the table's
  cloud, e.g. a Unity Catalog OSS server without cloud credentials configured. Tables on local storage (`file://`)
  need none.

## `DEFAULT_SCHEMA`

Koality names a table relative to `database_accessor`: `orders` is `uc.orders`, `sales.orders` is `uc.sales.orders`.
An unqualified name resolves in the attached catalog's default schema. Databricks reports one (the workspace's
default namespace); Unity Catalog OSS doesn't, so with it, set `DEFAULT_SCHEMA` in the `ATTACH` or always name tables
as `schema.table`. A schema named `main` needs `DEFAULT_SCHEMA` either way (see the extension's docs). The `ATTACH`
doesn't check that the schema exists; `koality validate --connect` reports a configured table it doesn't find.

## Results

With `result_table` (or `keys_table`) set, koality creates the table on the first run, as a managed Delta table
(`CREATE TABLE IF NOT EXISTS`), and appends a row per check on each run. Its schema (`dqm` above) must exist: the
extension can't create schemas, nor drop, alter or delete from tables, so create the schema, and clean up old rows,
in Databricks or with Unity Catalog's CLI. Creating a table needs a catalog that serves Unity Catalog's Delta API for
managed tables (Databricks, Unity Catalog OSS 0.7.0 as tested; 0.3.0 answers it with HTTP 404). Instead, the table can
be put in another database attached in `database_setup`, as `catalog.schema.table` (e.g. a DuckDB file:
`results.main.dqm_results`). To check without writing, leave `result_table` out and attach the catalog read-only:
`ATTACH 'main' AS uc (TYPE unity_catalog, SECRET databricks, DEFAULT_SCHEMA 'sales', READ_ONLY)`.

## What runs where

There's no query engine at the source: DuckDB reads the Delta files itself, pushing the columns and filters of
koality's query per table (or per part of its fetch) into the Delta scan, so only the files and row groups a day's filters select are read
(`koality explain --connect` shows the scan). [`aggregate_at_source`](../configuration.md#computing-aggregates-at-the-source)
therefore computes the aggregates in DuckDB too: it saves staging the rows, not reading them.

## Through a SQL warehouse

!!! warning "Not tested against Databricks"

    There's no Databricks emulator and the project has no Databricks workspace, so neither CI nor the maintainers have
    run koality through a SQL warehouse. What follows is from the extension's documentation and source. Opt-in live
    tests exist (`tests/live_databricks/`, see
    [CONTRIBUTING](https://github.com/ottogroup/koality/blob/main/CONTRIBUTING.md)); if you run them, or use koality
    this way, please report what you find in [issue #572](https://github.com/ottogroup/koality/issues/572).

The community [`databricks` extension](https://duckdb.org/community_extensions/extensions/databricks) attaches one
Unity Catalog catalog and runs SQL on a SQL warehouse through the
[SQL Statement Execution API](https://docs.databricks.com/api/workspace/statementexecution); it reads no Delta files.
It attaches the catalog as a DuckDB database (type `databricks`), so koality's default backend reads it as any other
catalog: no backend of its own is needed.

```yaml
name: orders-dqm
extensions:
  - name: databricks
    repository: community
database_setup: |
  CREATE SECRET dbx (
      TYPE databricks,
      HOST 'my-workspace.cloud.databricks.com',
      WAREHOUSE_ID 'abc123def456',
      TOKEN '${DATABRICKS_TOKEN}'
  );
  ATTACH 'main' AS dbx (TYPE databricks, SECRET dbx);
database_accessor: dbx
defaults:
  result_table: dqm.results    # dbx.dqm.results, a Delta table the warehouse creates
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: sales.orders      # dbx.sales.orders, i.e. main.sales.orders in Databricks
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

- **Credentials:** a personal access token (`TOKEN`), or a service principal's `CLIENT_ID` and `CLIENT_SECRET`
  (OAuth), in a secret of type `databricks`; pass them as [variables](../configuration.md#database-setup-variables).
  `WAREHOUSE_ID` may be given on the `ATTACH` instead of the secret.
- **Names:** a table is `schema.table` in the attached catalog. `ATTACH ... (SCHEMA 'sales')` exposes only that schema
  and makes it the default, so a table is then named `orders`. `information_schema` is hidden; `koality validate
  --connect` and a `SchemaCheck` get a table's columns from the extension's catalog metadata, which it caches.
- **What reaches the warehouse:** the extension sends the columns of koality's query per table (or part) and its filters,
  which the warehouse applies, so only the selected rows are transferred. It keeps in DuckDB the filters on `FLOAT`,
  `DOUBLE` and `JSON` columns and on columns with a collation (e.g. `UTF8_LCASE`, so text is compared exactly, as in
  DuckDB). A date filter on a `DATE` or `TIMESTAMP_NTZ` column reaches the warehouse (DuckDB turns a `TIMESTAMP_NTZ`'s
  day into a range); on a `TIMESTAMP` (with local time zone) column, DuckDB bounds the day only by optional filters,
  which the extension doesn't send (as of its source for DuckDB 2.0.1). A filter kept in DuckDB is applied to every
  row the other filters select.
- **[`aggregate_at_source`](../configuration.md#computing-aggregates-at-the-source)** computes the aggregates in
  DuckDB, on the columns the extension streams from the warehouse (a `COUNT(*)` asks the warehouse for the count). It
  saves staging the rows, not transferring them: koality has no backend that sends its aggregates through the
  extension's `databricks_query` (as it does with Snowflake's `snowflake_query`).
- **Results:** `result_table` and `keys_table` are created in the catalog (`CREATE TABLE`, which the extension's
  source implements, though its README lists only `CREATE TABLE AS` among the writes) and appended to with `INSERT`s,
  which the extension sends in batches, each committed on its own: a write that fails partway (e.g. of many failing
  rows' keys) can leave part of the run's rows. To check without writing, attach the
  catalog `READ_ONLY`, and leave out the tables or keep them in another attached database with
  [`result_accessor`](../results.md#results-in-another-database).
- **The warehouse** starts on the first metadata lookup (a serverless one in seconds, a classic one in minutes), and
  bills its running time; `koality explain --connect` shows DuckDB's plan, with no bytes or cost. A statement can wait
  for a busy warehouse; the extension's `dbx_statement_timeout_ms` setting (default 0, no limit) cancels it.

## Platforms

DuckDB's docs list the `unity_catalog` extension for Linux (`linux_amd64`, `linux_arm64`), macOS (`osx_amd64`,
`osx_arm64`) and Windows (`windows_amd64`); other platforms are a work in progress. CI tests it on Linux (amd64).
