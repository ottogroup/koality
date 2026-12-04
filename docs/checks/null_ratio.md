# NullRatioCheck

The share of NULL values in a column.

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
      - check_type: NullRatioCheck
        table: orders
        check_column: customer_id
        upper_threshold: 0.01   # at most 1% NULLs
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose NULLs are counted |

Plus the [options every check has](index.md#options-of-every-check).

## Value

NULL rows ÷ all rows of the day, rounded to 3 decimals, between 0 and 1. Named `<column>_null_ratio`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    CASE
        WHEN COUNT(*) = 0 THEN 0.0
        ELSE ROUND(COUNTIF(customer_id IS NULL) / COUNT(*), 3)
    END AS customer_id_null_ratio
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- Empty strings aren't NULL: to treat them as missing, check them with a `ValuesInSetCheck` or `RegexMatchCheck`.
- The ratio is rounded to 3 decimals, so a threshold finer than 0.001 can't be told apart.
