# API Reference

This section contains the complete API reference for Koality.

## Modules

### Core

- [checks](checks.md) - Data quality check classes
- [executor](executor.md) - Check execution logic
- [backends](backends.md) - Reading source tables and writing results per database type
- [models](models.md) - Pydantic configuration models
- [report](report.md) - Reports of a run's results (JSON, JUnit XML, Markdown)
- [alerts](alerts.md) - Alerts about failed checks (Slack, Microsoft Teams, webhooks)
- [adaptive](adaptive.md) - Adaptive thresholds from the checks' history in `result_table`

### Utilities

- [comparison](comparison.md) - How a column is compared with a value or column of another type
- [variant](variant.md) - How your SQL reads a `VARIANT` column's numbers
- [utils](utils.md) - Utility functions
- [exceptions](exceptions.md) - Exception classes
- [cli](cli.md) - Command-line interface