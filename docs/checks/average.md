# AverageCheck

The average of a numeric column.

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
      - check_type: AverageCheck
        table: orders
        check_column: amount
        lower_threshold: 10
        upper_threshold: 500
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a numeric column |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`AVG(column * 1e0)` over the day's rows, of DOUBLEs, as with `aggregate_at_source`, so that both give the same value
([#666](https://github.com/ottogroup/koality/issues/666)); NULLs are left out. Named `<column>_avg`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    AVG(amount * 1e0) AS amount_avg
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- If every value of the day is NULL, the average is NULL, and the check fails.
