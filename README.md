<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/ottogroup/koality/main/docs/assets/logo/lockup-dark.svg">
    <img src="https://raw.githubusercontent.com/ottogroup/koality/main/docs/assets/logo/lockup.svg" alt="Koality Logo" width="400">
  </picture>
</p>

<p align="center">
  <strong>Data quality checks in YAML, run by DuckDB, against the database you already have</strong>
</p>

<p align="center">
  <a href="https://github.com/ottogroup/koality/actions/workflows/tests.yml"><img src="https://github.com/ottogroup/koality/actions/workflows/tests.yml/badge.svg" alt="Tests"></a>
  <a href="https://github.com/ottogroup/koality/actions/workflows/release.yml"><img src="https://github.com/ottogroup/koality/actions/workflows/release.yml/badge.svg" alt="Release"></a>
  <a href="https://github.com/ottogroup/koality/actions/workflows/docs.yml"><img src="https://github.com/ottogroup/koality/actions/workflows/docs.yml/badge.svg" alt="Docs"></a>
  <a href="https://codecov.io/gh/ottogroup/koality"><img src="https://codecov.io/gh/ottogroup/koality/branch/main/graph/badge.svg" alt="Codecov"></a>
  <a href="https://pypi.org/project/koality/"><img src="https://img.shields.io/pypi/v/koality.svg" alt="PyPI version"></a>
  <a href="https://pypi.org/project/koality/"><img src="https://img.shields.io/pypi/status/koality.svg" alt="PyPI status"></a>
  <a href="https://pypi.org/project/koality/"><img src="https://img.shields.io/pypi/pyversions/koality.svg" alt="Python versions"></a>
  <a href="https://pepy.tech/project/koality"><img src="https://static.pepy.tech/personalized-badge/koality?period=month&units=international_system&left_color=grey&right_color=blue&left_text=PyPI%20downloads/month" alt="PyPI downloads"></a>
  <a href="https://github.com/ottogroup/koality/blob/main/LICENSE.md"><img src="https://img.shields.io/github/license/ottogroup/koality" alt="License"></a>
</p>

---

**koality** checks the quality of your data every day: you describe the checks in a YAML file (no NULL customer IDs,
no duplicate order IDs, at least 50 rows a day, a load that matches its source), and `koality run` computes them for
the day's rows, compares each value with its thresholds, reports the failures and keeps the results for monitoring.
The checks run in [DuckDB](https://duckdb.org/), which reads your tables in BigQuery, Snowflake, PostgreSQL, MySQL,
SQL Server, Parquet files on S3, Iceberg, a DuckDB file and
[more](https://ottogroup.github.io/koality/databases/), without a server to operate.

**[Documentation](https://ottogroup.github.io/koality/)** ·
[Quickstart](https://ottogroup.github.io/koality/quickstart/) ·
[Checks](https://ottogroup.github.io/koality/checks/) ·
[Configuration](https://ottogroup.github.io/koality/configuration/) ·
[Changelog](https://github.com/ottogroup/koality/blob/main/CHANGELOG.md) ·
[Upgrading from 1.x](https://ottogroup.github.io/koality/upgrading/)

## Why koality

- **A config, not code:** checks, thresholds and filters are YAML with defaults per run and per bundle, validated
  against a [JSON Schema](https://ottogroup.github.io/koality/schema.json) your editor can use.
- **29 check types:** from NULL ratios, duplicates and allowed values to drift, freshness, gaps, outliers, reconciliation
  between two tables, schema changes and your own SQL ([all checks](https://ottogroup.github.io/koality/checks/)).
- **Starts from your data:** `koality init --table orders` profiles a table and proposes checks with thresholds
  around the latest day's values.
- **Know before you run:** `koality validate --connect` checks the tables and columns, `koality explain` shows every
  query, and for BigQuery estimates its cost from free dry runs.
- **Results you can act on:** reports in Markdown, JSON or JUnit, alerts to Slack, Teams or a webhook, results and
  failing rows' keys appended to a table, and thresholds that adapt to a check's history.
- **Cheap on the source:** each table's rows are fetched once for all of its checks, or the aggregates computed at
  the source.

## Install

```bash
pip install koality
```

Or run it without installing: `uvx koality …`. koality needs Python 3.12 or newer.

Releases from 2.0.0 on carry attestations (PEP 740 on PyPI, build provenance on GitHub) that they were built from this
repository by its release workflow; [Verifying a release](https://ottogroup.github.io/koality/getting-started/#verifying-a-release)
shows how to check them.

koality follows [Semantic Versioning](https://semver.org/) since 1.0: the configuration format, the CLI (commands,
options, exit codes) and the documented Python API change incompatibly only in a new major version, which the
[changelog](https://github.com/ottogroup/koality/blob/main/CHANGELOG.md) marks **BREAKING**. Pin the major version,
e.g. `koality>=2,<3`.

**Upgrading from 1.x:** replace each `ValuesInSetCheck` (every configuration of 1.x's `koality init` has one) with a
`ValueSetCheck` with `direction: values_in_set`; [Upgrading from 1.x](https://ottogroup.github.io/koality/upgrading/)
lists what else changes with 2.0 and what to do.

## Example

`checks.yaml` checks a day of orders. Here `database_setup` creates the table in memory, so the example runs as is;
usually it attaches your database.

```yaml
name: orders
database_setup: |
  CREATE TABLE orders AS
    SELECT DATE '2024-01-01' + CAST(i % 10 AS INTEGER) AS order_date,
           i AS order_id,
           ['open', 'shipped', 'cancelled'][i % 3 + 1] AS status,
           IF(i % 7 = 0, NULL, i % 50) AS customer_id
    FROM range(1000) t(i)
database_accessor: ""
defaults:
  filters:
    partition_date:
      column: order_date
      value: "2024-01-10"   # or e.g. yesterday, for a daily run
      type: date
check_bundles:
  - name: orders
    defaults:
      table: orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 50
      - check_type: DuplicateCheck
        check_column: order_id
        upper_threshold: 0
      - check_type: ValueSetCheck
        direction: values_in_set
        check_column: status
        value_set: [open, shipped, cancelled]
        lower_threshold: 1
      - check_type: NullRatioCheck
        check_column: customer_id
        upper_threshold: 0.05
```

```bash
koality run --config_path checks.yaml --format markdown
```

prints this report (abridged: it also has the bundle, table, identifier and date, and lists the failures):

> ## ❌ koality: orders
>
> 4 checks: 3 passed, 1 failed, 0 errored.
>
> | | Check | Metric | Value | Thresholds |
> |---|---|---|---|---|
> | ✅ | 0: CountCheck | row_count | 100 | ≥ 50 |
> | ✅ | 1: DuplicateCheck | order_id_duplicates | 0 | ≤ 0 |
> | ✅ | 2: ValueSetCheck | status_values_in_set_ratio | 1 | ≥ 1 |
> | ❌ | 3: NullRatioCheck | customer_id_null_ratio | 0.14 | ≤ 0.05 |

The run exits with `1` because a check failed (`0` if all pass, `2` on an error), so a scheduler or CI job sees it.
The [Quickstart](https://ottogroup.github.io/koality/quickstart/) goes from a table to daily checks in ten minutes.

## Your database

`database_setup` attaches the database through a DuckDB extension, and `database_accessor` names it. For BigQuery:

```yaml
extensions:
  - name: bigquery
    repository: community
database_setup: |
  ATTACH 'project=${PROJECT_ID}' AS bq (TYPE bigquery);
database_accessor: bq
defaults:
  result_table: dqm.results   # where each run appends its results
```

```bash
koality run --config_path checks.yaml -dsv PROJECT_ID=my-gcp-project
```

| Database | Tested |
|---|---|
| DuckDB (in memory or a file), SQLite, DuckLake, Delta tables at a path (local) | in every CI run |
| PostgreSQL, MySQL, MariaDB, SQL Server, ClickHouse, Oracle, files on S3, files on Azure Blob Storage, files on Google Cloud Storage, Iceberg tables via a REST catalog, Delta tables in Unity Catalog OSS | in CI, against containers |
| Google BigQuery | in CI, against an emulator and live |
| Amazon Athena, Snowflake, Amazon Redshift, Databricks through a SQL warehouse | not tested against the service: opt-in live tests, never run in CI |
| Files on Azure Data Lake Storage Gen2, Delta tables at a path on object storage, Iceberg tables in AWS Glue, S3 Tables, Delta tables in Databricks' Unity Catalog, other databases DuckDB attaches | not tested |

Setup, credentials and secrets: [Databases](https://ottogroup.github.io/koality/databases/).

## Commands

| Command | What it does |
|---|---|
| `koality run` | Runs the checks, writes a report (`--format markdown\|json\|junit`) and sends the configured alerts |
| `koality init` | Writes a starter config, or with `--table` (or `--tables`) proposes checks and thresholds from tables' data |
| `koality validate` | Validates a config; with `--connect`, also that its tables and columns exist |
| `koality explain` | Shows each check's filters, thresholds and SQL; with `--connect`, the plans (and BigQuery's cost) |
| `koality setup`, `koality extensions install` | Installs DuckDB extensions ahead of a run, e.g. in a container image |
| `koality extensions list` | Lists the installed DuckDB extensions |
| `koality print` | Prints the config as it's resolved, after the defaults are applied |
| `koality schema` | Prints the config's JSON Schema (`--included`: that of an included file of bundles) |
| `koality --version` | Shows koality's version and the DuckDB version it runs on |

Recipes: [GitHub Actions](https://ottogroup.github.io/koality/recipes/github-actions/),
[Airflow](https://ottogroup.github.io/koality/recipes/airflow/).

## From Python

```python
from pathlib import Path

from koality import CheckExecutor
from koality.models import Config

with CheckExecutor(Config.from_yaml(Path("checks.yaml").read_text())) as executor:
    results = executor.run()
if executor.check_failed:
    print(executor.get_failed_checks_msg())
```

## Contributing

Issues and pull requests are welcome; [CONTRIBUTING.md](https://github.com/ottogroup/koality/blob/main/CONTRIBUTING.md) explains the setup (`uv sync --all-groups`),
the tests (`poe test`) and the checks a pull request needs.

## License

MIT, see [LICENSE.md](https://github.com/ottogroup/koality/blob/main/LICENSE.md). We would like to thank [Norbert Maager](https://github.com/norbertmaager), the
original inventor of koality.
