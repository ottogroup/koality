# Databases

koality runs its checks in DuckDB. It reads the source tables through a database DuckDB attaches in `database_setup`,
usually through one of DuckDB's extensions, and the `database_accessor` names that database
([Database Connection](../configuration.md#database-connection)).

## Support

koality's contract suite runs every check type against each tested database below. The "Tested" column says where:

- **every run:** in every CI job and in `poe test`;
- **CI, emulated:** in CI against an emulator or a container, with `poe test_services` locally (needs Docker);
- **CI, live:** against the real service, when CI has its credentials.

| Database | Through | Tested | Setup |
|---|---|---|---|
| DuckDB (in memory or a file) | DuckDB itself | every run | [Database Connection](../configuration.md#database-connection) |
| SQLite | the `sqlite` extension | every run | as a DuckDB file, `ATTACH 'f.db' AS src (TYPE sqlite)` |
| DuckLake (metadata in a DuckDB file, data in a directory) | the `ducklake` extension | every run | [DuckLake](ducklake.md) |
| PostgreSQL | the `postgres` extension | CI, emulated (Postgres 17) | [PostgreSQL](postgres.md) |
| MySQL, MariaDB | the `mysql` extension | CI, emulated (MySQL 8.4, MariaDB 11.4) | [MySQL and MariaDB](mysql.md) |
| SQL Server | the community `mssql` extension | CI, emulated (SQL Server 2022) | [SQL Server](sqlserver.md) |
| ClickHouse | the community `clickhouse_scanner` extension | CI, emulated (ClickHouse 25.8) | [ClickHouse](clickhouse.md) |
| Oracle | the community `oracle_scanner` or `oracle` extension | not tested: the services suite has no Oracle yet ([#571](https://github.com/ottogroup/koality/issues/571)) | [Oracle](oracle.md) |
| Files on S3 (Parquet, CSV, JSON) | the `httpfs` extension | CI, emulated (moto) | [AWS](aws.md) |
| Files on Azure Blob Storage | the `azure` extension | CI, emulated (Azurite) | [Files and Delta tables](files.md) |
| Files on Azure Data Lake Storage Gen2 (`abfss://`) | the `azure` extension | not tested | [Files and Delta tables](files.md) |
| Files on Google Cloud Storage | the `httpfs` extension | CI, emulated (fake-gcs-server) | [Files and Delta tables](files.md) |
| Delta tables at a path (local) | the `delta` extension | every run | [Files and Delta tables](files.md#delta-tables) |
| Delta tables at a path on object storage | the `delta` extension | not tested | [Files and Delta tables](files.md#delta-tables) |
| Iceberg tables via a REST catalog | the `iceberg` extension | CI, emulated (Iceberg REST fixture) | [AWS](aws.md) |
| Iceberg tables in AWS Glue, S3 Tables | the `iceberg` extension | not tested; follows DuckDB's docs | [AWS](aws.md) |
| Delta tables in Unity Catalog OSS | the `unity_catalog` and `delta` extensions | CI, emulated (Unity Catalog OSS 0.7.0) | [Databricks and Unity Catalog](unity-catalog.md) |
| Delta tables in Databricks' Unity Catalog | the `unity_catalog` and `delta` extensions | not tested; follows DuckDB's docs | [Databricks and Unity Catalog](unity-catalog.md) |
| Databricks through a SQL warehouse | the community `databricks` extension | not tested against Databricks: opt-in live tests exist, never run ([#572](https://github.com/ottogroup/koality/issues/572)) | [Databricks and Unity Catalog](unity-catalog.md#through-a-sql-warehouse) |
| Google BigQuery | the community `bigquery` extension | CI, emulated and live | [Configuration examples](../configuration.md#examples) |
| Other databases DuckDB attaches (e.g. MotherDuck) | their extension | not tested | as a DuckDB file |
| Amazon Athena | AWS's `athena` extension (repository `aws.amazon.com`) | not tested live: opt-in live tests exist, never run ([#189](https://github.com/ottogroup/koality/issues/189)) | [AWS](aws.md#amazon-athena) |
| Snowflake | the community `snowflake` extension (needs the ADBC Snowflake driver) | not tested against Snowflake: opt-in live tests exist, never run ([#448](https://github.com/ottogroup/koality/issues/448)) | [Snowflake](snowflake.md) |
| Amazon Redshift | AWS's `redshift` extension (repository `aws.amazon.com`) | not tested against Redshift: opt-in live tests exist, never run ([#567](https://github.com/ottogroup/koality/issues/567)) | [Amazon Redshift](redshift.md) |

A database DuckDB attaches as a catalog works through the default backend, so an untested one is likely to work: try
it with `koality validate --connect` and `koality explain --connect`. One that needs its own SQL can get its own
[backend](../machinery/backends.md).

## Credentials and secrets

Keep credentials out of the configuration file:

- **DuckDB secrets:** databases and object storage take their credentials from
  [DuckDB secrets](../configuration.md#secrets), created in `database_setup`. Prefer a provider that finds the
  credentials itself, such as `credential_chain` for AWS, over a key written into the secret.
- **Variables:** where a value must be given, write a `${VAR}` placeholder in `database_setup` and set it at run time
  with `-dsv VAR=value` or the `DATABASE_SETUP_VARIABLES` environment variable
  ([Database Setup Variables](../configuration.md#database-setup-variables)). koality masks the values (of 4 characters or
  more) in its error messages.
- **Cloud identities:** BigQuery uses Google's application default credentials by default (e.g. `gcloud auth
  application-default login` locally, a service account or workload identity federation in CI). AWS's
  `credential_chain` reads the environment, `~/.aws` and instance or task roles.
- **BigQuery secrets:** to use another identity than the application default credentials, create a DuckDB secret of
  type `bigquery` (e.g. with `SERVICE_ACCOUNT_PATH`, `EXTERNAL_ACCOUNT_PATH` for workload identity federation, or a
  short-lived `ACCESS_TOKEN`) and name it in the `ATTACH`; `billing_project=` in the attach string bills the queries to
  another project than the data's. See the extension's
  [authentication and secrets](https://hafenkran.github.io/duckdb-bigquery/getting-started/authentication-and-secrets/):

  ```sql
  CREATE SECRET koality_bq (TYPE bigquery, SCOPE 'bq://my-gcp-project', SERVICE_ACCOUNT_PATH '${KEY_FILE}');
  -- without READ_ONLY when the run writes a result_table or keys_table (see below)
  ATTACH 'project=my-gcp-project billing_project=my-billing-project' AS bq (TYPE bigquery, READ_ONLY, SECRET koality_bq);
  ```

- **Read-only access:** koality only reads the source tables, so attach them `READ_ONLY` where the extension supports
  it and give its user read rights. Only a `result_table` or `keys_table` needs write rights (on the schema where
  koality creates it). In BigQuery, a `READ_ONLY` attachment rejects every write (koality writes through
  `bigquery_execute`), so a run with a `result_table` or `keys_table` in BigQuery attaches the project without it; to
  keep the project read-only, put the tables in another attached database with
  [`result_accessor`](../results.md#results-in-another-database).
