# DuckLake

Koality checks tables in a [DuckLake](https://ducklake.select/) through DuckDB's core
[`ducklake` extension](https://duckdb.org/docs/stable/core_extensions/ducklake), which attaches the lake as a DuckDB
catalog: its metadata in a database (a DuckDB file, Postgres, SQLite or MySQL), its data as Parquet files in a
directory or object storage. It uses koality's default backend, and every test run runs every check type against a
DuckLake with its metadata in a DuckDB file and its data in a local directory, including writing results and keys to
it.

## Configuration

```yaml
name: orders-dqm
extensions:
  - ducklake              # installed and loaded before database_setup (`koality setup` installs it ahead of a run)
database_setup: |
  ATTACH 'ducklake:metadata.ducklake' AS lake (DATA_PATH 'lake_files/');
database_accessor: lake   # the name the lake is attached as
defaults:
  result_table: results   # in the lake, next to the checked tables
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

With the metadata in Postgres and the data on S3, the attach names both; S3's credentials come from a
[DuckDB secret](../configuration.md#secrets) (see [AWS](aws.md)), the Postgres password from a variable passed at run
time (`-dsv PG_PASSWORD="$PG_PASSWORD"`, see [PostgreSQL](postgres.md)). It also needs the `postgres`, `httpfs` and
`aws` (for `credential_chain`) extensions: list them under `extensions` too, so `koality setup` installs them:

```sql
CREATE SECRET lake_s3 (TYPE s3, PROVIDER credential_chain);
ATTACH 'ducklake:postgres:dbname=lake host=db.example.com user=koality password=${PG_PASSWORD}' AS lake
    (DATA_PATH 's3://my-bucket/lake/');
```

## Results

With `result_table` (and `keys_table`) set, koality creates the table in the lake if it doesn't exist yet and appends a
row per check, as in a DuckDB file; the lake writes it as Parquet files, with a snapshot per write. Adaptive
thresholds read their history from it.

A DuckLake whose metadata is a DuckDB file serves one client at a time: one DuckDB connection, also across processes
(so two overlapping runs on it fail to attach it). Close a connection that has it attached before running koality on
it (from Python, give `CheckExecutor` that connection instead), and keep the metadata in Postgres, MySQL or SQLite for
runs that overlap.
