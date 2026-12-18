# ValueSetCheck

A column against a set of values, in one of two directions: are its values in the set (no unexpected values), or do
the set's values occur (none missing)? The set is fixed (`value_set`), or the column's values of the days before the
checked day (`reference_days`), which finds a value that stopped arriving, or a new one, without a list of values.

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
      - check_type: ValueSetCheck
        table: orders
        check_column: shop
        value_set: [DE, AT, CH, NL]
        direction: set_in_values
        lower_threshold: 1    # all of them occur
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values are compared |
| `direction` | yes | `values_in_set`: are the day's values in the set; `set_in_values`: do the set's values occur on the day |
| `value_set` | one of the two | a fixed set, as a list (also for a single value) |
| `reference_days` | one of the two | the set is the column's values in this many days before the checked day (at least 1) |
| a filter with `type: date` | with `reference_days` | the checked day; the days before it are the reference |

Plus the [options every check has](index.md#options-of-every-check). `direction` has no default; neither it nor
`reference_days` is taken from the defaults: set them on the check.

## Value

| `direction` | with `value_set` | with `reference_days` |
|---|---|---|
| `values_in_set` | the day's rows whose value is in the set ÷ the day's rows, `<column>_values_in_set_ratio` | the day's rows whose value occurred in the days before ÷ the day's rows, `<column>_known_values_ratio` |
| `set_in_values` | the set's values that occur on the day ÷ the set's values, `<column>_expected_values_ratio` | the days before's values that occur on the day ÷ the days before's values, `<column>_reference_values_ratio` |

Each is between 0 and 1; `values_in_set` is a share of **rows**, `set_in_values` of **distinct values**. The check
passes if `lower_threshold <= value <= upper_threshold`. Each combination has its own name, so several can check one
column. With a `value_set`, `values_in_set` is what 1.x's `ValuesInSetCheck` was, under the same name: a check moved
over keeps its history in `result_table` ([upgrading](../upgrading.md#removed-valuesinsetcheck)).

A failed check lists what made it fail: the most frequent values not in the set, the set's values that don't occur, the
day's values that didn't occur before, or the days before's values that don't occur on the day (with their rows
before, the most frequent first); above `upper_threshold`, the others.

## Values that stopped arriving

With `reference_days`, the expected values are the column's values of the days before:

```yaml
defaults:
  filters:
    partition_date:
      column: order_date
      value: "2024-01-31"
      type: date
check_bundles:
  - name: orders
    checks:
      - check_type: ValueSetCheck
        table: orders
        check_column: shop
        reference_days: 7      # the shops of the 7 days before 2024-01-31
        direction: set_in_values
        lower_threshold: 1     # all of them occur on 2024-01-31
      - check_type: ValueSetCheck
        table: orders
        check_column: status
        reference_days: 28
        direction: values_in_set
        lower_threshold: 0.99  # at most 1% of the day's rows have a status not seen in the 28 days before
```

The rows of the checked day and the `reference_days` days before it are read. Without values in the days before (e.g.
a new table), `set_in_values` expects nothing: its value is 1. Its query counts the distinct values of the days before,
of the day and of both in one pass (those of both are the first two minus the third), so it's computed at the source
with `aggregate_at_source` too; `values_in_set`'s isn't (it compares each row's value with the days before).

## Generated SQL

The query koality runs for the first example, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    (MAX(CASE WHEN shop = 'AT' THEN 1 ELSE 0 END)
        + MAX(CASE WHEN shop = 'CH' THEN 1 ELSE 0 END)
        + MAX(CASE WHEN shop = 'DE' THEN 1 ELSE 0 END)
        + MAX(CASE WHEN shop = 'NL' THEN 1 ELSE 0 END)) * 1e0 / 4 AS shop_expected_values_ratio
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- With `values_in_set`, a NULL value isn't in the set, so NULLs lower the ratio; `set_in_values` ignores them.
- With `set_in_values`, each value of the set is compared with the column, so values that are equal to it (e.g. a date
  and its midnight timestamp) each occur; a set of 1,000 values is a query of 1,000 comparisons.
- Values are compared as written: `"NO"` and `"no"` differ. Unquoted `yes`, `no`, `on` and `off` stay text, but quote
  values that look like numbers or dates to keep them text.
- A set with numbers or booleans (e.g. `[1, 2]` or `[x, 5]`) is compared as text with a text column (`IN ('1', '2')`, so
  `'01'` isn't `1`, `1.0` is `'1.0'` and `true` is `'true'`), as written with another column (on a number column, its
  text must be numbers), by the rule for
  [a value and a column of another type](../configuration.md#comparing-a-value-with-a-column-of-another-type). With
  `aggregate_at_source`, it's computed at a source DuckDB reads (e.g. a DuckDB file, Postgres or MySQL), but on fetched
  rows where the source's SQL can't tell a text column by its type or compares text by a collation (e.g. BigQuery,
  Snowflake, SQL Server, Athena) ([#585](https://github.com/ottogroup/koality/issues/585)).
- A value that occurs only on some days (e.g. a shop that sells on weekdays) is missing on the others with
  `set_in_values`: lower `lower_threshold`.
- With `reference_days` and no date filter, the check is a configuration error (`koality validate` reports it; in
  Python, `create_checks` and `executor.run()` raise a `KoalityError`, while `Config` accepts it).
- A day without rows fails as missing data (`data_exists`), but with `reference_days` and `set_in_values`, where only
  a window without rows does: a day without rows misses all the days before's values, so its value is 0.
- The value's name doesn't include `reference_days`: after changing it, a check's earlier results (e.g. the history
  of its `adaptive_thresholds`) are those of the other window.
