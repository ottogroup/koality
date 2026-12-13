# ValuesInSetCheck

!!! warning "Deprecated"
    Use the [`ValueSetCheck`](value_set.md) with `direction: values_in_set` instead: the same value under the same
    name (`<column>_values_in_set_ratio`), so a check's history in `result_table` (e.g. of its `adaptive_thresholds`)
    carries over. `koality validate` and `koality run` warn about a `ValuesInSetCheck`; koality 2.0 removes it
    ([#452](https://github.com/ottogroup/koality/issues/452)). The example below as a `ValueSetCheck`:

    ```yaml
    - check_type: ValueSetCheck
      table: orders
      check_column: status
      value_set: [open, shipped, cancelled]
      direction: values_in_set
      lower_threshold: 1.0
    ```

The share of values that are one of a set of values.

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
      - check_type: ValuesInSetCheck
        table: orders
        check_column: status
        value_set: [open, shipped, cancelled]
        lower_threshold: 1.0    # every value is one of these
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values are compared |
| `value_set` | yes | the allowed values, as a list (also for a single value) |

Plus the [options every check has](index.md#options-of-every-check).

## Value

Rows whose value is in the set ÷ all rows of the day, between 0 and 1. Named `<column>_values_in_set_ratio`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    AVG(IF(status IN ('cancelled', 'open', 'shipped'), 1, 0)) AS status_values_in_set_ratio
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- A NULL value isn't in the set, so NULLs lower the ratio.
- Values are compared as written: `"NO"` and `"no"` differ. Unquoted `yes`, `no`, `on` and `off` stay text, but quote values that look like numbers or dates to keep them text.
- A set with numbers or booleans (e.g. `[1, 2]` or `[x, 5]`) is compared as text with a text column (`IN ('1', '2')`, so `'01'` isn't `1`), as written with another column (on a number column, its text must be numbers). With `aggregate_at_source`, it's computed at a source DuckDB reads (e.g. a DuckDB file, Postgres or MySQL), but on fetched rows where the source's SQL can't tell a text column by its type or compares text by a collation (e.g. BigQuery, Snowflake, SQL Server, ClickHouse, Oracle, Athena) ([#585](https://github.com/ottogroup/koality/issues/585)).
