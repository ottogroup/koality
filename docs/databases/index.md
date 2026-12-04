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
| DuckDB, in memory or a file | DuckDB itself | every run | [Database Connection](../configuration.md#database-connection) |
| SQLite | the `sqlite` extension | every run | as a DuckDB file, `ATTACH 'f.db' AS src (TYPE sqlite)` |
| PostgreSQL | the `postgres` extension | CI, emulated (Postgres 17) | [PostgreSQL](postgres.md) |
| Files on S3 (Parquet, CSV, JSON) | the `httpfs` extension | CI, emulated (moto) | [AWS](aws.md) |
| Iceberg tables via a REST catalog | the `iceberg` extension | CI, emulated (Iceberg REST fixture) | [AWS](aws.md) |
| Iceberg tables in AWS Glue, S3 Tables | the `iceberg` extension | not tested; follows DuckDB's docs | [AWS](aws.md) |
| Google BigQuery | the community `bigquery` extension | CI, emulated and live | [Configuration examples](../configuration.md#examples) |
| Other databases DuckDB attaches (e.g. MySQL, MotherDuck) | their extension | not tested | as a DuckDB file |
| Amazon Athena | | not supported yet ([an issue](https://github.com/ottogroup/koality/issues/189)) | |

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
- **Cloud identities:** BigQuery uses Google's application default credentials (e.g. `gcloud auth
  application-default login` locally, a service account or workload identity federation in CI). AWS's
  `credential_chain` reads the environment, `~/.aws` and instance or task roles.
- **Read-only access:** koality only reads the source tables, so attach them `READ_ONLY` where the extension supports
  it and give its user read rights. Only a `result_table` needs write rights (on the schema where koality creates it).
