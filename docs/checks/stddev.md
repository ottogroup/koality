# StddevCheck

The standard deviation of a numeric column: how much its values spread, e.g. to notice a constant or
suddenly scattered price.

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
      - check_type: StddevCheck
        table: orders
        check_column: amount
        lower_threshold: 1      # not (almost) the same amount everywhere
        upper_threshold: 500
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a numeric column |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`STDDEV_SAMP(column)`, the sample standard deviation, over the day's rows; NULLs are left out. Named
`<column>_stddev`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    STDDEV_SAMP(amount) AS amount_stddev
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- With fewer than two values, the standard deviation is NULL, and the check fails.
- A few extreme values dominate it; a [`QuantileCheck`](quantile.md) or the [`IqrOutlierCheck`](iqr_outlier.md)
  is more robust.
- It's computed in floating point: integers from 2<sup>53</sup> (about 9 · 10<sup>15</sup>), e.g. IDs, that differ by
  less than a `DOUBLE` tells apart have a standard deviation of 0.
