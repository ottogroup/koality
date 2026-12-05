# DuplicateCheck

The number of rows whose value in a column, or whose combination of values in several columns (a composite key),
repeats another row's.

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
| `check_column` | yes, or `check_columns` | the column whose values must be unique |
| `check_columns` | no | instead of `check_column`, the columns (at least two) whose combinations must be unique, e.g. `[order_id, line]` |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`COUNT(*) - COUNT(DISTINCT column)` over the day's rows: 0 if every value is unique. Named `<column>_duplicates`.
With `check_columns`, `COUNT(*) - COUNT(DISTINCT (column1, column2, …))`, named e.g. `order_id_line_duplicates`; the
results' `COLUMN` lists the columns (`order_id, line`), and a `check_column` from the defaults doesn't apply. The check passes if `lower_threshold <= value <= upper_threshold`.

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

- NULLs count as duplicates: `COUNT(DISTINCT …)` leaves them out, so every NULL row adds 1. With `check_columns`,
  a combination with NULLs counts like any other: two rows `(1, NULL)` are one duplicate, one isn't.
- The value is a count, not a share: scale its threshold with the table's size.
