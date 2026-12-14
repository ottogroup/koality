# Welcome to Koality

Koality is a Python library for data quality checks and monitoring based on DuckDB. It provides a flexible framework for validating data in tables, detecting anomalies, and ensuring data quality across your data pipelines.

## Features

- **Multiple Check Types**: Null ratio, regex matching, value sets, duplicates, counts, match rates, and more
- **YAML Configuration**: Define checks declaratively in YAML files with global defaults and check bundles
- **DuckDB Backend**: Fast, in-process analytical database for executing checks
- **CLI Interface**: Run checks from the command line with `koality`
- **Extensible**: Easy to add custom check types by extending base classes
- **Result Persistence**: Store check results in database tables for historical tracking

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

Counts, NULL ratios, regular expressions, allowed values, duplicates, averages, minimums and maximums, value
frequencies, match rates between tables, count changes from the days before and IQR outliers: see [Checks](checks/index.md),
with a page per check.

## Documentation

- [Quickstart](quickstart.md) - From a table to running checks in ten minutes
- [Getting Started](getting-started.md) - Installation and first steps
- [Configuration](configuration.md) - YAML configuration reference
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
