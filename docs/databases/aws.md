# AWS: S3 files and Iceberg tables

Koality reads data on AWS where it lives, through DuckDB extensions and without any AWS library: Parquet or CSV files
on S3 through `httpfs`, and Iceberg tables (in the AWS Glue Data Catalog, Amazon S3 Tables or any Iceberg REST
catalog) through `iceberg`. CI runs every check type against S3 (emulated by [moto](https://docs.getmoto.org/)) and an
Iceberg REST catalog with its warehouse on S3, and writes results to Iceberg.

Tables only reachable through Amazon Athena (views, Lake Formation permissions) can be read through AWS's DuckDB
[`athena` extension](#amazon-athena), which CI can't test, as there's no Athena emulator.

## Credentials

Both routes use an S3 secret. With `PROVIDER credential_chain`, DuckDB finds credentials as the AWS CLI does, through
its `aws` extension; list it in `extensions` so that `koality setup` installs it ahead of a run:

```sql
CREATE SECRET aws (TYPE s3, PROVIDER credential_chain, REGION 'eu-central-1');
-- or a named profile, e.g. after `aws sso login --profile analytics`
CREATE SECRET aws (TYPE s3, PROVIDER credential_chain, CHAIN 'sso', PROFILE 'analytics');
-- or an assumed role
CREATE SECRET aws (
    TYPE s3, PROVIDER credential_chain, CHAIN 'sts',
    ASSUME_ROLE_ARN 'arn:aws:iam::123456789012:role/koality', REGION 'eu-central-1'
);
```

See DuckDB's [S3 API](https://duckdb.org/docs/stable/core_extensions/httpfs/s3api) and
[`aws` extension](https://duckdb.org/docs/stable/core_extensions/aws) docs for all options.

## Parquet and CSV files on S3

Files have no catalog, so `database_setup` creates a view per table, and `database_accessor: memory` (the name of
DuckDB's in-memory database, where the views live) makes koality read each view like an attached table: once per
run, with only the columns and rows the checks need, rather than once per check.

```yaml
name: orders-dqm
extensions:
  - httpfs
  - aws                    # for PROVIDER credential_chain
database_setup: |
  CREATE SECRET aws (TYPE s3, PROVIDER credential_chain, REGION 'eu-central-1');
  CREATE VIEW orders AS
      SELECT * FROM read_parquet('s3://my-bucket/orders/*/*.parquet', hive_partitioning = true);
database_accessor: memory
defaults:
  filters:
    partition_date:
      column: order_date   # e.g. a hive partition column: s3://my-bucket/orders/order_date=2024-01-05/…
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: orders        # the view
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
      - check_type: NullRatioCheck
        check_column: amount
        upper_threshold: 0.01
```

For CSV files, use `read_csv` instead of `read_parquet`; files on Azure or Google Cloud Storage and Delta tables follow
the same recipe ([Files and Delta tables](files.md)). With hive partitioning, DuckDB reads only the files of the
partitions that the date filter on the partition column selects. To write results, point `result_table` at a
database that can store a table, e.g. a DuckDB file or Postgres attached in `database_setup`, as files on S3 can't
take inserts. Name it as `catalog.schema.table` (e.g. `results.main.dqm_results`): with `database_accessor: memory`,
a two-part name is read as a schema in `memory`.

## Iceberg tables

Attach the catalog with DuckDB's [`iceberg` extension](https://duckdb.org/docs/stable/core_extensions/iceberg/overview);
tables are then named `namespace.table`, relative to `database_accessor`:

```yaml
name: orders-dqm
extensions:
  - iceberg
  - httpfs
  - aws
database_setup: |
  CREATE SECRET aws (TYPE s3, PROVIDER credential_chain, REGION 'eu-central-1');
  -- AWS Glue Data Catalog (the warehouse is the account ID)
  ATTACH '123456789012' AS lake (TYPE iceberg, ENDPOINT_TYPE 'glue');
database_accessor: lake
defaults:
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: sales.orders  # namespace.table
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

The other catalogs attach the same way:

```sql
-- Amazon S3 Tables (the warehouse is the table bucket's ARN)
ATTACH 'arn:aws:s3tables:eu-central-1:123456789012:bucket/my-table-bucket' AS lake (TYPE iceberg, ENDPOINT_TYPE s3_tables);
-- Any Iceberg REST catalog, with a secret of TYPE iceberg holding its OAuth2 credentials
ATTACH 'warehouse' AS lake (TYPE iceberg, ENDPOINT 'https://catalog.example.com', SECRET catalog_secret);
```

CI tests the REST catalog route; the Glue and S3 Tables lines follow DuckDB's
[catalog docs](https://duckdb.org/docs/stable/core_extensions/iceberg/catalogs) (which also cover AWS China regions,
where `ENDPOINT_TYPE` doesn't work).

With a REST catalog, `result_table` can be an Iceberg table too, e.g. `dqm.results` (the namespace must exist):
koality creates it on the first run and appends a row per check. If DuckDB reports that the table metadata has no
`metadata-log`, as some catalogs write it, add `SET iceberg_use_metadata_log = false;` to `database_setup`.

## Amazon Athena

AWS publishes a DuckDB [`athena` extension](https://duckdb.org/docs/stable/extensions/thirdparty_extensions/aws/athena/overview)
in its own extension repository, `aws.amazon.com`, which DuckDB knows. It attaches Athena's catalog: koality reads
its tables like any attached database's, through the default backend, and the extension runs the fetch query on
Athena (with filter pushdown).

```yaml
name: orders-dqm
extensions:
  - aws                    # for PROVIDER credential_chain
  - name: athena
    repository: aws.amazon.com
database_setup: |
  CREATE SECRET aws_identity (TYPE aws, PROVIDER credential_chain, REFRESH 'auto');
  ATTACH 'athena://eu-central-1' AS ath (TYPE athena, WorkGroup 'primary', Catalog 'AwsDataCatalog', Database 'my_db');
  ATTACH 'results.duckdb' AS results;
database_accessor: ath
defaults:
  result_table: results.main.dqm_results   # Athena is read-only
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: my_db.orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

`koality setup` (or `koality extensions install athena@aws.amazon.com`, e.g. in a Docker image) installs it ahead of
a run. The extension only reads, so point `result_table` (and `keys_table`) at another database, e.g. a DuckDB file
or Postgres attached in `database_setup`, as `catalog.schema.table`.

Koality picks its Athena backend for the attached catalog: it reads as the default backend does (Athena runs the
extension's queries on its DuckDB engine, in DuckDB's SQL) and refuses a `result_table` or `keys_table` in Athena's
catalog with a clear message, before any check queries Athena (and `koality validate --connect` reports it).

**Not tested against Athena yet.** There's no Athena emulator and the project has no AWS account, so neither CI nor
the maintainers have run koality against a real workgroup. Opt-in live tests exist for that (`tests/live_athena/`,
see [CONTRIBUTING](https://github.com/ottogroup/koality/blob/main/CONTRIBUTING.md)); if you run them, or use koality
with Athena, please report what you find in [issue #189](https://github.com/ottogroup/koality/issues/189).
