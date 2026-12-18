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
        min_history: 7
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a numeric column, e.g. a daily aggregate |
| `interval_days` | yes | how many days before the checked day the quartiles cover |
| `how` | yes | `both`, `upper` or `lower`: which outliers fail the check |
| `iqr_factor` | yes | the IQR multiplier, from 1.5 (Tukey's outliers) to 3 (far out) |
| `min_history` | yes | the values (not NULL) the days before need at least, or the check is an `ERROR`, e.g. 7 for daily data (quartiles of a few values swing widely) |
| a filter with `type: date` | yes | the checked day |

Plus the [options every check has](index.md#options-of-every-check), except `lower_threshold` and `upper_threshold`,
which koality ignores for this check.

## Value

The day's value, or with several rows on the day, its most extreme one: the largest for `how: upper`, the smallest for `lower`, the one farthest from the middle of the quartiles for `both`, and NaN before any (so any row that is an outlier fails the check). A day whose rows are all NULL has the value NULL, which fails, also with `missing_data: pass`: a day with rows isn't missing data ([#886](https://github.com/ottogroup/koality/issues/886)). The thresholds aren't configured but computed from the days before: `q25 − iqr_factor × (q75 − q25)` and `q75 + iqr_factor × (q75 − q25)`. Named `<column>_outlier_iqr_<how>_<factor>`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day and the days before (see `koality explain`):

```sql
WITH
    base AS (
        SELECT
            CAST(order_date AS DATE) AS koality_day,
            revenue AS koality_value
        FROM
            "daily_revenue"
        WHERE
            CAST(order_date AS DATE) BETWEEN (DATE '2024-01-31' - INTERVAL 28 DAY)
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
            QUANTILE_CONT(CAST(koality_value AS DOUBLE), 0.75) AS q75,
            COUNT(koality_value) AS koality_history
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
        ORDER BY isnan(CAST(koality_value AS DOUBLE)) DESC NULLS LAST, ABS(CAST(koality_value AS DOUBLE) - (percentiles.q25 + percentiles.q75) / 2) DESC NULLS LAST, CAST(koality_value AS DOUBLE) DESC NULLS LAST
        LIMIT 1
    )
SELECT
    *
FROM
    stats
```

## Pitfalls

- Configured thresholds are ignored: `how` picks the sides whose computed threshold applies, and the other side is open
  (`upper` has no lower bound, `lower` no upper bound).
- With fewer than `min_history` values in the days before (e.g. a new table), the check is an `ERROR` saying so, as
  quartiles of a single value (or a few) would fail any other one; likewise with NaN or so many infinite ones that a
  quartile is NaN or infinite, or values so far apart (near ±1.8e308) that a threshold overflows `DOUBLE`. With
  `monitor_only`, it records the day's value with open thresholds instead (with several rows the largest for `both`).
  `min_history` counts values, not days: with several rows per day, one earlier day can be enough, and with days
  without rows (e.g. weekdays only) the window holds fewer values than days.
- Days before whose values are all equal (e.g. a constant count) have an interquartile range of 0: any other value
  fails the check, by design, as a constant metric that changes is an outlier (10 after days of 10 passes, 11 fails).
  `iqr_factor` can't widen that (it multiplies 0). To allow a change around a metric that's usually constant, check it
  against fixed thresholds instead (e.g. a [`CountCheck`](count.md) with `lower_threshold` and `upper_threshold`), or
  a [`RelCountChangeCheck`](rel_count_change.md) for a relative change, or learn them from its history with
  [`adaptive_thresholds`](index.md#adaptive-thresholds) and `method: pct_change`, which allows a relative change
  around a constant ([#317](https://github.com/ottogroup/koality/issues/317)).
- With several rows on the day, the quartiles also come from every row of the days before: a day's rows are compared
  with the earlier rows, not with earlier days' aggregates. To check a daily total, check a table or view of totals.
