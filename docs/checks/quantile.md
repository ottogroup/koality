# QuantileCheck

A quantile of a numeric column, e.g. the median or the 95th percentile of a delivery time, which a few
extreme values move less than the average or the maximum.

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
      - check_type: QuantileCheck
        table: orders
        check_column: delivery_hours
        quantile: 0.95
        upper_threshold: 72     # 95% of the orders delivered within 3 days
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a numeric column |
| `quantile` | yes | from 0 to 1, e.g. 0.5 for the median or 0.95 for the 95th percentile |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`QUANTILE_CONT(column * 1e0, quantile)` over the day's rows, interpolated between the two nearest values as DOUBLEs
(also of a `DECIMAL` column, whose own interpolation DuckDB would cut off at its scale:
[#664](https://github.com/ottogroup/koality/issues/664)); NULLs are
left out. Named `<column>_quantile_<quantile>`, e.g. `delivery_hours_quantile_0_95`. The check passes if
`lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    QUANTILE_CONT(delivery_hours * 1e0, 0.95) AS delivery_hours_quantile_0_95
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- If every value of the day is NULL, the quantile is NULL, and the check fails.
- The value is interpolated, so it may be a value the column doesn't have (e.g. 2.5 between 2 and 3).
- Only for numbers: a date or text column errors.
