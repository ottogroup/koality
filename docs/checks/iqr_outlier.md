# IqrOutlierCheck

Whether the day's value of a column is an outlier, by the interquartile range of the days before.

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
      - check_type: IqrOutlierCheck
        table: daily_revenue
        check_column: revenue
        interval_days: 28
        how: both
        iqr_factor: 1.5
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a numeric column, one value per day (e.g. a daily aggregate) |
| `interval_days` | yes | how many days before the checked day the quartiles cover |
| `how` | yes | `both`, `upper` or `lower`: which outliers fail the check |
| `iqr_factor` | yes | the IQR multiplier, at least 1.5 |
| a filter with `type: date` | yes | the checked day |

Plus the [options every check has](index.md#options-of-every-check), except `lower_threshold` and `upper_threshold`,
which koality ignores for this check.

## Value

The day's value; the thresholds aren't configured but computed from the days before: `q25 − iqr_factor × (q75 − q25)` and `q75 + iqr_factor × (q75 − q25)`. Named `<column>_outlier_iqr_<how>_<factor>`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day and the days before (see `koality explain`):

```sql
WITH
    base AS (
        SELECT
            DATE(order_date) AS koality_day,
            revenue AS koality_value
        FROM
            "daily_revenue"
        WHERE
            DATE(order_date) BETWEEN (DATE '2024-01-31' - INTERVAL 28 DAY)
            AND DATE '2024-01-31'
    ),
    compare AS (
        SELECT * FROM base WHERE koality_day < DATE '2024-01-31'
    ),
    slice AS (
        SELECT * FROM base WHERE koality_day = DATE '2024-01-31'
    ),
    percentiles AS (
        SELECT
            QUANTILE_CONT(CAST(koality_value AS DOUBLE), 0.25) AS q25,
            QUANTILE_CONT(CAST(koality_value AS DOUBLE), 0.75) AS q75
        FROM
            compare
    ),
    stats AS (
        SELECT
            * exclude (koality_value),
            koality_value AS revenue_outlier_iqr_both_1_5,
            (percentiles.q25 - 1.5 * (percentiles.q75 - percentiles.q25)) AS lower_threshold,
            (percentiles.q75 + 1.5 * (percentiles.q75 - percentiles.q25)) AS upper_threshold,
        FROM
            slice
        LEFT JOIN percentiles
        ON TRUE
    )
SELECT
    *
FROM
    stats
```

## Pitfalls

- Configured thresholds are ignored: `how` picks the sides whose computed threshold applies, and the other side is open
  (`upper` has no lower bound, `lower` no upper bound).
- Without values in the days before (e.g. a new table), or with NaN or so many infinite ones that a quartile is NaN or
  infinite, there is no finite interquartile range, and the check is an `ERROR` saying so (with `monitor_only`, it
  records the day's value with open thresholds); likewise with values so far apart (near ±1.8e308) that a threshold
  overflows `DOUBLE`.
- It expects one row per day (a daily aggregate). With several, only the first row returned is compared ([an issue](https://github.com/ottogroup/koality/issues/195)).
