# RelChangeCheck

How much the day's aggregate of a column (e.g. its revenue, a sum) differs from the average of the days before,
optionally only of the same weekday, so that a weekly pattern (e.g. weekends) doesn't need wide thresholds.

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
      - check_type: RelChangeCheck
        table: orders
        check_column: revenue
        aggregate: sum
        rolling_days: 28
        period: 7               # only every 7th day before: the same weekday, 4 of them
        lower_threshold: -0.3   # at most 30% less than the average of the last 4 Wednesdays
        upper_threshold: 0.3
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column aggregated per day; `"*"` counts rows (with `aggregate: count`) |
| `aggregate` | yes | the aggregate per day: `count` (non-NULL values, or rows), `distinct_count`, `sum`, `avg`, `min` or `max`; not taken from the defaults |
| `rolling_days` | yes | how many days before the checked day the average covers |
| `period` | no | every how many days before the checked day count, e.g. 7 for the same weekday; 1 (default) for every day; at most `rolling_days` |
| a filter with `type: date` | yes | the checked day |

Plus the [options every check has](index.md#options-of-every-check).

## Value

(the day's aggregate − the average of the days compared with) ÷ the absolute value of that average, rounded to 9
decimals to leave out floating-point error (e.g. of an average of `DOUBLE`s), so that a change below 5e-10 is 0: 0 means
no change, −0.5 half as much, and an increase is positive also from a negative average. The days compared with are those
of the `rolling_days` days before the checked day that are a multiple of `period` days before it. Named
`<column>_<aggregate>_rel_change`, e.g. `revenue_sum_rel_change`, or `row_count_rel_change` for rows. The check passes
if `lower_threshold <= value <= upper_threshold`.

`aggregate: count` and `distinct_count` compare the counts [`RelCountChangeCheck`](rel_count_change.md) compares
with `distinct: false` and `true`; this check adds the other aggregates and `period`. As there, a checked day without
rows has a count of 0, so with [`missing_data: pass`](index.md#missing-data) it's a change of −100% from the days
before, compared with the thresholds; `sum`, `avg`, `min` and `max` are NULL then, and pass without a value
([#638](https://github.com/ottogroup/koality/issues/638)).

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day and the days before (see
`koality explain`):

```sql
WITH
    days AS (
        SELECT
            CAST(order_date AS DATE) AS koality_day,
            CAST(SUM(revenue) AS DOUBLE) AS koality_value
        FROM
            "orders"
        WHERE
            CAST(order_date AS DATE) BETWEEN (DATE '2024-01-31' - INTERVAL 28 DAY)
            AND DATE '2024-01-31'
        GROUP BY
            CAST(order_date AS DATE)
    ),
    history AS (
        SELECT
            AVG(koality_value) AS koality_average
        FROM
            days
        WHERE
            koality_day < DATE '2024-01-31'
            AND date_diff('day', koality_day, DATE '2024-01-31') % 7 = 0
    ),
    checked AS (
        SELECT
            MAX(koality_value) AS koality_value
        FROM
            days
        WHERE
            koality_day = DATE '2024-01-31'
    )
SELECT
    CASE
        WHEN koality_average = 0 AND koality_value = 0 THEN 0.0
        WHEN koality_average = 0 THEN SIGN(koality_value) * CAST('Infinity' AS DOUBLE)
        ELSE ROUND((koality_value - koality_average) / ABS(koality_average), 9)
    END AS revenue_sum_rel_change
FROM
    checked
JOIN
    history
ON TRUE
```

A failed check's diagnostics list the aggregate of the checked day and of each day it was compared with.

## Pitfalls

- **An average of 0:** if the days compared with had an aggregate of 0 (e.g. no values of a column), the change is
  0 if the checked day's is 0 too, and infinite otherwise (from none to some isn't no change), negative for a
  negative aggregate; an `upper_threshold` (or a `lower_threshold`) fails it.
- **No history:** days without rows, or whose aggregate is NULL (e.g. a sum of only NULLs), are left out of the
  average, not counted as 0. Without any such day among those compared with (e.g. a new table), the value is NULL,
  and the check fails until there is history; so does a checked day whose aggregate is NULL.
- **`period` and `rolling_days`:** `rolling_days` is the window in days, not the number of days compared with:
  `rolling_days: 28` with `period: 7` compares with 4 days, `rolling_days: 7` with `period: 7` with 1.
- **Only numbers:** `sum`, `avg`, `min` and `max` of a date or text column are the check's error. Numbers stored as text
  need a `cast`, e.g. `cast: DOUBLE`: as text, `'9'` is above `'100'`
  ([#837](https://github.com/ottogroup/koality/issues/837)).
- **The name** has neither `period` nor `rolling_days`: two checks of the same column and aggregate (e.g. against
  every day and against the same weekday) need a `metric_name` each, or koality rejects the config; and a check
  whose `period` changes keeps its name, so its history in `result_table` (e.g. for `adaptive_thresholds`) mixes
  both.
- Not computed at the source with `aggregate_at_source`: its rows of the checked day and the days before are fetched.
