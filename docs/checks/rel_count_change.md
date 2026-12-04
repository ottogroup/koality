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
        check_column: "*"     # rows; a column counts its distinct values
        rolling_days: 7
        lower_threshold: -0.3   # at most 30% fewer than the 7-day average
        upper_threshold: 0.3
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | `"*"` counts rows; a column counts its distinct values per day |
| `rolling_days` | yes | how many days before the checked day the average covers |
| a filter with `type: date` | yes | the checked day |

Plus the [options every check has](index.md#options-of-every-check).

## Value

(the day's count − the average count of the `rolling_days` days before) ÷ that average, rounded to 3 decimals: 0 means no change, −0.5 half as many. Named `row_count_change` or `<column>_count_change`. The check passes if `lower_threshold <= value <= upper_threshold`.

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
            AVG(dist_cnt) AS rolling_avg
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
        WHEN rolling_avg = 0 THEN 0.0
        ELSE ROUND((dist_cnt - rolling_avg) / rolling_avg, 3)
    END AS row_count_change
FROM
    dist_cnt_helper
JOIN
    rolling_avgs
ON TRUE
```

## Pitfalls

- Days without rows are left out of the average, not counted as 0: the average is that of the days with rows.
- Without rows in the days before (e.g. a new table), the value is NULL, and the check fails until there is history.
