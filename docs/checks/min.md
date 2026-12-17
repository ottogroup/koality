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

- The value is compared as a number, so the column must be numeric: a date column is the check's error (`ERROR`:
  `the value ... is not a number`), and the other checks run
  ([#200](https://github.com/ottogroup/koality/issues/200)).
- **`VARIANT` columns:** the smallest of its numbers, whatever their types. A value that isn't a number, e.g. a date or
  text, is the check's error, which names `cast: DOUBLE` ([#850](https://github.com/ottogroup/koality/issues/850)).
- **Numbers stored as text:** a text column (also an ENUM or JSON) is the check's error too, also with
  `aggregate_at_source` and in `koality validate --connect`: `'10'` would be the smallest of `'9'`, `'10'` and `'100'`.
  Set `cast: DOUBLE` (or a `DECIMAL`) on the check to compare its values as numbers; one that isn't a number is NULL
  then, which the check leaves out ([#837](https://github.com/ottogroup/koality/issues/837)).
- **`UNION` and `BIT` columns** are the check's error as well: DuckDB orders a `UNION` by its members, the text `'9'`
  above the number 100, and a `BIT` isn't the number its digits spell. Check a member (`check_column: amount.num`), or
  a `BIT` with `cast: HUGEINT` ([#864](https://github.com/ottogroup/koality/issues/864)).
