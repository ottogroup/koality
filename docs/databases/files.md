# Files and Delta tables

Files have no catalog of tables, so koality reads them through views: `database_setup` creates a view per table over
DuckDB's reader for the files (`read_parquet`, `read_csv`, `read_json`, `delta_scan`, ...), and
`database_accessor: memory` (the name of DuckDB's in-memory database, where the views live) makes koality read each
view like an attached table: once per run, with only the columns and rows the checks need, rather than once per
check. (Where checks of other days read other columns, e.g. a rolling window's next to the day's, each such part of
the fetch reads the view again: a file DuckDB can't skip rows of by their date, e.g. a CSV, is read once per part.) The same recipe serves every place DuckDB reads files from: a local directory, S3, Azure Blob Storage, Google
Cloud Storage or an HTTP server; only the secret and the URL differ.

| Files | URL | Extension | Tested |
|---|---|---|---|
| Local | a path | DuckDB itself | every run (Delta tables) |
| Amazon S3 (and S3-compatible stores) | `s3://bucket/...` | `httpfs` | CI, emulated (moto); see [AWS](aws.md) |
| Azure Blob Storage | `az://container/...` | `azure` | CI, emulated (Azurite) |
| Azure Data Lake Storage Gen2 | `abfss://container@account.dfs.core.windows.net/...` | `azure` | not tested (Azurite has no ADLS endpoint) |
| Google Cloud Storage | `gs://bucket/...` | `httpfs` | CI, emulated (fake-gcs-server) |
| Delta tables at a path | a path or one of the URLs above | `delta` | every run (local); on object storage not tested |

## The recipe

```yaml
name: orders-dqm
extensions:
  - azure
database_setup: |
  CREATE SECRET lake (TYPE azure, PROVIDER credential_chain, ACCOUNT_NAME 'mylake');
  CREATE VIEW orders AS
      SELECT * FROM read_parquet('az://exports/orders/*/*.parquet', hive_partitioning = true);
  CREATE VIEW customers AS SELECT * FROM read_parquet('az://exports/customers/*.parquet');
database_accessor: memory
defaults:
  filters:
    partition_date:
      column: order_date   # e.g. a hive partition column: az://exports/orders/order_date=2024-01-05/…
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

- **Partitions:** with hive partitioning, DuckDB reads only the files of the partitions the date filter on the
  partition column selects (CI pins it on Azure and GCS).
- **Other formats:** `read_csv`, `read_json` and, with the `excel` extension, `read_xlsx` work the same; so do
  `https://` URLs through `httpfs`.
- **Results:** files can't take inserts, so point `result_table` (and `keys_table`) at a database that can store a
  table, attached in `database_setup`, e.g. a DuckDB file (`ATTACH 'dqm.duckdb' AS results`) or Postgres, with
  `result_accessor: results` ([Results in another database](../results.md#results-in-another-database)) or a name
  `catalog.schema.table` (e.g. `results.main.dqm_results`): with `database_accessor: memory`, a two-part name is read
  as a schema in `memory`.

## Azure Blob Storage and ADLS Gen2

DuckDB's [`azure` extension](https://duckdb.org/docs/stable/core_extensions/azure) reads `az://` (Blob Storage)
and `abfss://` (ADLS Gen2) URLs; list `azure` in `extensions`. Its secret is of `TYPE azure`, e.g.:

```sql
-- the Azure CLI's login, environment variables or a managed identity
CREATE SECRET lake (TYPE azure, PROVIDER credential_chain, CHAIN 'cli;env;managed_identity', ACCOUNT_NAME 'mylake');
-- a service principal
CREATE SECRET lake (
    TYPE azure, PROVIDER service_principal, ACCOUNT_NAME 'mylake',
    TENANT_ID '${AZURE_TENANT_ID}', CLIENT_ID '${AZURE_CLIENT_ID}', CLIENT_SECRET '${AZURE_CLIENT_SECRET}'
);
-- or a storage account's connection string
CREATE SECRET lake (TYPE azure, CONNECTION_STRING '${AZURE_STORAGE_CONNECTION_STRING}');
```

CI reads `az://` files from Azurite, Azure's storage emulator, with a connection string. ADLS Gen2's `abfss://` goes
through the account's DFS endpoint, which Azurite doesn't emulate, so it isn't tested.

## Google Cloud Storage

`gs://` URLs go through `httpfs`, with HMAC keys (of a service account, created in the bucket's
interoperability settings) in a secret of `TYPE gcs`:

```sql
CREATE SECRET exports (TYPE gcs, KEY_ID '${GCS_HMAC_KEY_ID}', SECRET '${GCS_HMAC_SECRET}');
CREATE VIEW orders AS
    SELECT * FROM read_parquet('gs://my-exports/orders/*/*.parquet', hive_partitioning = true);
```

BigQuery exports (`EXPORT DATA`) to GCS are read this way. CI reads `gs://` files from fake-gcs-server, a GCS
emulator.

## Delta tables

DuckDB's [`delta` extension](https://duckdb.org/docs/stable/core_extensions/delta) reads a Delta table at a path, e.g.
one written by Spark, Microsoft Fabric or delta-rs; list `delta` in `extensions` (and the store's extension and
secret, as above, for a table on object storage). For Delta tables in Unity Catalog, see
[Databricks and Unity Catalog](unity-catalog.md).

**A view per table**, as for files, is the general recipe:

```yaml
name: lake-dqm
extensions:
  - delta
database_setup: |
  CREATE VIEW orders AS SELECT * FROM delta_scan('/data/lake/orders');
  CREATE VIEW customers AS SELECT * FROM delta_scan('/data/lake/customers');
database_accessor: memory
defaults:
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
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

Keep `database_accessor: memory` here: without it, koality reads the views directly, and a check whose query reads
a view twice (e.g. an `IqrOutlierCheck`) fails with the `delta` extension's `DeltaScan serialization not
implemented`. A date filter on a partition column selects only that partition's files.

**An attached table** works too: `ATTACH '/data/lake/orders' AS orders (TYPE delta)` attaches one Delta table as a
catalog with that one table, named like the catalog (`orders.main.orders`). So `table` is the attachment's name, not
the table's directory, and only one table can be the `database_accessor`; tables in other attachments are named
`catalog.main.catalog`. A `result_table` or `keys_table` in Delta needs an attachment of its own, named like it, as a
Delta catalog creates only the table it's named like. `result_accessor` (which keeps both tables in one database)
serves only one of them, named like its attachment; with both, name each fully:

```yaml
name: lake-dqm
extensions:
  - delta
database_setup: |
  ATTACH '/data/lake/orders' AS orders (TYPE delta);
  ATTACH '/data/dqm/results' AS results (TYPE delta);  -- created on the first run
database_accessor: orders
defaults:
  table: orders
  result_table: results.main.results
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

CI runs every check type against Delta tables in a local directory (written by DuckDB, partitioned by date) through
views, and writes results and failing keys to attached Delta tables; Delta tables on object storage aren't tested.
