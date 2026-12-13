# RelCountChangeCheck

How much the day's count differs from the average of the days before.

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
      - check_type: RelCountChangeCheck
        table: orders
        check_column: "*"     # rows; a column counts its distinct values (or, with distinct: false, all of them)
        rolling_days: 7
        lower_threshold: -0.3   # at most 30% fewer than the 7-day average
        upper_threshold: 0.3
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | `"*"` counts rows; a column counts its values per day (see `distinct`) |
| `rolling_days` | yes | how many days before the checked day the average covers |
| `distinct` | no | `true` (default): a column's distinct values are counted; `false`: all its non-NULL values; rows are counted either way |
| a filter with `type: date` | yes | the checked day |

Plus the [options every check has](index.md#options-of-every-check).

## Value

(the day's count − the average count of the `rolling_days` days before) ÷ that average: 0 means no change, −0.5 half as many. Named `row_count_change`, `<column>_count_change` or, with `distinct: false`, `<column>_value_count_change`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day and the days before (see `koality explain`):

```sql
WITH
    base AS (
        SELECT
            CAST(order_date AS DATE) AS date_col_cast,
            COUNT(*) AS dist_cnt
        FROM
            "orders"
        WHERE
            CAST(order_date AS DATE) BETWEEN (DATE '2024-01-31' - INTERVAL 7 DAY)
            AND DATE '2024-01-31'
        GROUP BY
            CAST(order_date AS DATE)
    ),
    rolling_avgs AS (
        SELECT
            SUM(dist_cnt) AS rolling_sum,
            COUNT(*) AS rolling_count
        FROM
            base
        WHERE
            date_col_cast BETWEEN (DATE '2024-01-31' - INTERVAL 7 DAY)
            AND
            (DATE '2024-01-31' - INTERVAL 1 DAY)
    ),
    -- Helper is needed to cover case where no current data is available
    dist_cnt_helper AS (
        SELECT
            MAX(dist_cnt) AS dist_cnt
        FROM
            (
                SELECT dist_cnt FROM base WHERE date_col_cast = DATE '2024-01-31'
                UNION ALL
                SELECT 0 AS dist_cnt
            )
    )
SELECT
    CASE
        WHEN rolling_sum = 0 THEN IF(dist_cnt = 0, 0.0, CAST('Infinity' AS DOUBLE))
        -- (count - average) / average of whole numbers: one rounding, no floating-point error before it
        ELSE (dist_cnt * rolling_count - rolling_sum) * 1e0 / rolling_sum
    END AS row_count_change
FROM
    dist_cnt_helper
JOIN
    rolling_avgs
ON TRUE
```

## Pitfalls

- **No count before:** if the days before had no count (e.g. an always-NULL column), the change is 0 if the checked
  day has none either, and infinity if it has some (from none to some isn't no change), which an `upper_threshold`
  fails.
- `distinct` isn't taken from the defaults, where it is a `CountCheck`'s option (with another default): set it on
  the check.
- Days without rows are left out of the average, not counted as 0: the average is that of the days with rows.
- Without rows in the days before (e.g. a new table), the value is NULL, and the check fails until there is history.
