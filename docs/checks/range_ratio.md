# RangeRatioCheck

The share of a column's values within a range, e.g. prices from 0 to 10000; unlike a
[`MinCheck`](min.md) or [`MaxCheck`](max.md), a few values outside the range can be allowed.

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
      - check_type: RangeRatioCheck
        table: orders
        check_column: price
        min_value: 0
        max_value: 10000
        lower_threshold: 0.999  # at most 0.1% of the prices outside
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values are compared with the range |
| `min_value` | one of the two | the range's lower bound, included: a number, or e.g. a date (`2024-01-01`) or timestamp (`2024-01-01T12:00:00`) |
| `max_value` | one of the two | the range's upper bound, included |

Plus the [options every check has](index.md#options-of-every-check).

## Value

The share (0 to 1) of the day's rows whose value is within the range, bounds included; a NULL isn't. Named
`<column>_range_ratio`. The check passes if `lower_threshold <= value <= upper_threshold`.

A failed check lists the most frequent values outside the range ([diagnostics](../results.md#diagnostics)).

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    AVG(IF(price >= 0 AND price <= 10000, 1, 0)) AS price_range_ratio
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- NULLs count as outside the range; to leave them out, add a filter `{column: price, operator: "!=", value: null}`
  (`price IS NOT NULL`), and check them with a [`NullRatioCheck`](null_ratio.md).
- A text bound (e.g. `"9"`, quoted in YAML) with a text column compares alphabetically (`'10' < '9'`), which suits ISO
  dates or codes of one length. For numbers stored as text, write the bounds as numbers and set `cast: DOUBLE` on the
  check; without the `cast`, number bounds are an `ERROR`.
- A bound of another type than the column's isn't rounded to it: 11 is above `max_value: "10.6"`, and a day before
  `min_value: "2024-01-01T12:00:00"`, see
  [comparing a value with a column of another type](../configuration.md#comparing-a-value-with-a-column-of-another-type).
