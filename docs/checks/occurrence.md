# OccurrenceCheck

How often the most (or least) frequent value of a column occurs.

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
      - check_type: OccurrenceCheck
        table: orders
        check_column: product_id
        max_or_min: max
        upper_threshold: 500    # no product ordered more than 500 times a day
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values are counted |
| `max_or_min` | yes | `max`: the most frequent value's count; `min`: the least frequent's |

Plus the [options every check has](index.md#options-of-every-check).

## Value

The rows are grouped by the column's value; the value is the largest (`max`) or smallest (`min`) group's size. Named `<column>_occurrence_max` or `_min`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    product_id, COUNT(*) AS product_id_occurrence_max
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
GROUP BY product_id
ORDER BY product_id_occurrence_max DESC
LIMIT 1  -- only the first entry is needed
```

## Pitfalls

- With `max`, set an `upper_threshold`; with `min`, a `lower_threshold`. The other bound rarely means much.
- NULLs form a group of their own.
