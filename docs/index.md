# Welcome to Koality

Koality is a Python library for data quality checks and monitoring based on DuckDB. It provides a flexible framework for validating data in tables, detecting anomalies, and ensuring data quality across your data pipelines.

## Features

- **A config, not code:** checks, thresholds and filters are YAML with defaults per run and per bundle, validated
  against a [JSON Schema](configuration.md#editor-support) your editor can use.
- **29 check types:** from NULL ratios, duplicates and allowed values to drift, freshness, gaps, outliers,
  reconciliation between two tables, schema changes and your own SQL ([all checks](checks/index.md)).
- **Your own database:** the checks run in DuckDB, which reads your tables in BigQuery, PostgreSQL, S3, Iceberg, a
  DuckDB file and more, without a server to operate ([databases](databases/index.md)).
- **Starts from your data:** `koality init --table orders` profiles a table and proposes checks with thresholds
  around the latest day's values.
- **Know before you run:** `koality validate --connect` checks the tables and columns, `koality explain` shows every
  query, and for BigQuery estimates its cost from free dry runs.
- **Results you can act on:** `koality run` writes reports in Markdown, JSON or JUnit, sends alerts to Slack, Teams
  or a webhook, appends the results and failing rows' keys to a table, and adapts thresholds to a check's history
  ([results](results.md)).
- **Cheap on the source:** each table's rows are fetched once for all of its checks, or the aggregates computed at
  the source ([`aggregate_at_source`](configuration.md#computing-aggregates-at-the-source)).
- **Your own checks and sources:** a check of your own SQL is a
  [`CustomSqlCheck`](checks/custom_sql.md) or [`ConditionCheck`](checks/condition.md); another database is a backend
  of your own ([`register_backend()`](machinery/backends.md)). A new check type is a change of koality itself.

## Quick Start

```python
from pathlib import Path

from koality import CheckExecutor
from koality.models import Config

# Load configuration from YAML (as `koality run` reads it, e.g. an unquoted NO stays text)
config = Config.from_yaml(Path("checks.yaml").read_text())

# Execute checks; the with block closes the connection the executor opened
with CheckExecutor(config) as executor:
    results = executor.run()

# Check for failures
if executor.check_failed:
    print(executor.get_failed_checks_msg())
```

## Installation

```bash
pip install koality
```

Or with uv:

```bash
uv add koality
```

## Available Checks

29 check types: counts, NULL ratios, regular expressions, allowed values, duplicates, distinct ratios, ranges, string
lengths, averages, sums, standard deviations, quantiles, minimums and maximums, value frequencies, IQR outliers,
drift, count and value changes from the days before, freshness, lag, date gaps, match rates, reconciliation and row
differences between tables, schemas, conditions and custom SQL: see [Checks](checks/index.md), with a page per check.

## Documentation

- [Quickstart](quickstart.md) - From a table to running checks in ten minutes
- [Getting Started](getting-started.md) - Installation and first steps
- [Configuration](configuration.md) - YAML configuration reference
- [Identifier filters](identifier_filters.md) and the [identifier placeholder](identifier_placeholder.md) - How
  results are named per shop, tenant or region
- [Checks](checks/index.md) - Every check type, with its SQL and pitfalls
- [Results](results.md) - Result fields, the result table, exit codes and the log file
- [Databases](databases/index.md) - What's supported and tested, credentials and secrets
- [Security model](security.md) - What koality trusts, configurations from others, personal data
- Recipes - Running koality in [GitHub Actions](recipes/github-actions.md) and [Airflow](recipes/airflow.md)
- [API Reference](machinery/index.md) - Full API documentation

## About

Koality is developed at the Otto Group by
[Otto Group data.works](https://de.linkedin.com/company/otto-group-data-works) and
[Otto Group one.O](https://www.og1o.com).
