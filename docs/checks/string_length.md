# StringLengthCheck

The shortest, longest or average length of a text column's values, e.g. to find truncated or padded IDs.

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
      - check_type: StringLengthCheck
        table: orders
        check_column: sku
        aggregate: max
        upper_threshold: 32     # the target column holds at most 32 characters
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a text column |
| `aggregate` | yes | which length the thresholds apply to: `min`, `max` or `avg` |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`MIN`, `MAX` or `AVG` of `LENGTH(column)`, in characters (not bytes), over the day's rows; NULLs are left out.
Named `<column>_<aggregate>_length`, e.g. `sku_max_length`. The check passes if
`lower_threshold <= value <= upper_threshold`.

A failed `max` check lists the values longer than its upper threshold, a failed `min` check those shorter than its
lower threshold ([diagnostics](../results.md#diagnostics)).

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    MAX(LENGTH(sku)) AS sku_max_length
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- If every value of the day is NULL, the length is NULL, and the check fails.
- Spaces count: a padded value is longer than it looks.
