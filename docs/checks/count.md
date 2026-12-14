# CountCheck

Counts the rows of the checked day, the non-NULL values of a column, or its distinct values.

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
      - check_type: CountCheck
        table: orders
        check_column: "*"     # rows; a column counts its non-NULL values
        lower_threshold: 1000
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | `"*"` counts rows; a column counts its non-NULL values |
| `distinct` | no (`false`) | count the column's distinct values instead; not with `"*"` |

Plus the [options every check has](index.md#options-of-every-check).

## Value

`COUNT(*)`, `COUNT(column)` or `COUNT(DISTINCT column)` over the rows the filters select. Named `row_count`, `<column>_count` or `<column>_distinct_count`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    COUNT(*) AS row_count
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- A column's count leaves NULLs out: use `"*"` to count rows.
- `distinct: true` with `check_column: "*"` is a configuration error (`koality validate` reports it; in Python,
  `create_checks` and `executor.run()` raise a `KoalityError`, while `Config` accepts it).
- A day without rows fails the check as missing data (`data_exists`) before the count is compared, so a `lower_threshold` of 0 doesn't make an empty day pass; with [`missing_data: pass`](index.md#missing-data), no rows count 0, compared with the thresholds.
