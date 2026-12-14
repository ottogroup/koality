# MinCheck

The smallest value of a column.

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
      - check_type: MinCheck
        table: orders
        check_column: amount
        lower_threshold: 0      # no negative amounts
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a numeric column |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`MIN(column)` over the day's rows. Named `<column>_min`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    MIN(amount) AS amount_min
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- The value is compared as a number, so the column must be numeric: a date column, or a text column whose
  value isn't a number, is the check's error (`ERROR`: `the value ... is not a number`), and the other checks run; a
  text column of numbers is compared by its text, where `'9'` is above `'10'`
  ([#200](https://github.com/ottogroup/koality/issues/200)).
