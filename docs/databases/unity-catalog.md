# Databricks and Unity Catalog

Koality checks Delta tables in a Unity Catalog, on Databricks or [Unity Catalog OSS](https://www.unitycatalog.io/),
through DuckDB's core [`unity_catalog` extension](https://duckdb.org/docs/current/core_extensions/unity_catalog),
which attaches a catalog as a DuckDB database and reads (and writes) its tables' Delta files with the `delta`
extension. It uses koality's default backend. CI runs every check type against Unity Catalog OSS 0.7.0 (the contract
suite against emulated services), including writing results to it; Databricks itself isn't tested
([#449](https://github.com/ottogroup/koality/issues/449)).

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
koality's one query per table into the Delta scan, so only the files and row groups a day's filters select are read
(`koality explain --connect` shows the scan). [`aggregate_at_source`](../configuration.md#computing-aggregates-at-the-source)
therefore computes the aggregates in DuckDB too: it saves staging the rows, not reading them.

## Platforms

DuckDB's docs list the `unity_catalog` extension for Linux (`linux_amd64`, `linux_arm64`), macOS (`osx_amd64`,
`osx_arm64`) and Windows (`windows_amd64`); other platforms are a work in progress. CI tests it on Linux (amd64).
