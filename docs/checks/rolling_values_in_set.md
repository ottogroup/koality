# RollingValuesInSetCheck

Like the [`ValueSetCheck`](value_set.md) with a `value_set` and `direction: values_in_set`, over the checked day and
the `rolling_days` days before it (14 by default). For the checked day alone, use the `ValueSetCheck`.

```yaml
defaults:
  filters:
    partition_date:
      column: order_date
      value: "2024-01-31"   # e.g. yesterday in a daily run
      type: date
check_bundles:
  - name: orders
    checks:
      - check_type: RollingValuesInSetCheck
        table: orders
        check_column: payment_method
        value_set: [card, invoice, paypal]
        rolling_days: 7   # the day and the 7 days before it
        lower_threshold: 0.99
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values are compared |
| `value_set` | yes | the allowed values |
| `rolling_days` | no | how many days before the checked day the window covers (default 14, at least 1) |
| a filter with `type: date` | yes | the checked day; the window is the `rolling_days` days before it and the day |

Plus the [options every check has](index.md#options-of-every-check).

## Value

Rows whose value is in the set ÷ all rows of the window, between 0 and 1. Named `<column>_rolling_values_in_set_ratio`. The check passes if `lower_threshold <= value <= upper_threshold`.

A window without rows (for the other filters) fails as missing data (`data_exists`); a window with some rows is
checked, also if the checked day has none.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the window (see `koality explain`):

```sql
SELECT
    AVG(IF(payment_method IN ('card', 'invoice', 'paypal'), 1, 0)) AS payment_method_rolling_values_in_set_ratio
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) BETWEEN (DATE '2024-01-31' - INTERVAL 7 DAY) AND DATE '2024-01-31'
```

## Pitfalls

- Without a date filter, the check is a configuration error (`koality validate` reports it; in Python, `create_checks`
  and `executor.run()` raise a `KoalityError`, while `Config` accepts it).
- A set with numbers or booleans (e.g. `[1, 2]` or `[x, 5]`) is compared as text with a text column (`IN ('1', '2')`, so
  `'01'` isn't `1`), as written with another column (on a number column, its text must be numbers). With
  `aggregate_at_source`, it's computed at a source DuckDB reads (e.g. a DuckDB file, Postgres or MySQL), but on fetched
  rows where the source's SQL can't tell a text column by its type or compares text by a collation (e.g. BigQuery,
  Snowflake, SQL Server, ClickHouse, Oracle, Athena) ([#585](https://github.com/ottogroup/koality/issues/585)).
- The fetched data covers the window, so the run reads `rolling_days` + 1 days of rows.
- `rolling_days` isn't taken from the defaults, where it is a `RelCountChangeCheck`'s option: set it on the check.
- The value's name doesn't include `rolling_days`: after changing it, a check's earlier results (e.g. the history
  of its `adaptive_thresholds`) are those of the other window.
