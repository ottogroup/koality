# DuplicateCheck

The number of rows whose value in a column repeats another row's.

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
      - check_type: DuplicateCheck
        table: orders
        check_column: order_id
        upper_threshold: 0      # no duplicate order IDs
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values must be unique |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`COUNT(*) - COUNT(DISTINCT column)` over the day's rows: 0 if every value is unique. Named `<column>_duplicates`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    COUNT(*) - COUNT(DISTINCT order_id) AS order_id_duplicates
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- NULLs count as duplicates: `COUNT(DISTINCT …)` leaves them out, so every NULL row adds 1.
- The value is a count, not a share: scale its threshold with the table's size.
