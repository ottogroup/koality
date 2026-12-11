# DistinctRatioCheck

A column's distinct values divided by its values: 1 for a key, near a known level for e.g. customers per order.
Unlike a [`CountCheck`](count.md) with `distinct: true`, its thresholds don't follow the day's volume, and it drops
when a column collapses to a default value or a join fans out rows.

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
      - check_type: DistinctRatioCheck
        table: orders
        check_column: customer_id
        lower_threshold: 0.6   # at most about 1.7 orders per customer
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values are compared |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`COUNT(DISTINCT column) / COUNT(column)` over the rows the filters select, between 0 and 1. Named
`<column>_distinct_ratio`. The check passes if `lower_threshold <= value <= upper_threshold`. A failed check below its
`lower_threshold` lists the most repeated values.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    COUNT(DISTINCT customer_id) * 1e0 / NULLIF(COUNT(customer_id), 0) AS customer_id_distinct_ratio
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- NULLs are left out of both counts; a day whose values are all NULL has no ratio (NULL), which fails the check. A
  [`NullRatioCheck`](null_ratio.md) checks the NULLs.
- The ratio of a key is 1 only if each value occurs once: a [`DuplicateCheck`](duplicate.md) counts the repeated
  ones, NULLs included.
