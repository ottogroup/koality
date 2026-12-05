# SumCheck

The sum of a numeric column, e.g. a day's revenue.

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
      - check_type: SumCheck
        table: orders
        check_column: amount
        lower_threshold: 100000   # at least 100k revenue a day
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a numeric column |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`SUM(column)` over the day's rows; NULLs are left out. Named `<column>_sum`. The check passes if
`lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    SUM(amount) AS amount_sum
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- If every value of the day is NULL, the sum is NULL (not 0), and the check fails.
- A sum grows with the number of rows: a day with fewer rows (e.g. a weekend) has a smaller sum.
  [`adaptive_thresholds`](index.md#adaptive-thresholds) can follow such patterns.
