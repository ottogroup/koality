# ConditionCheck

The share of rows meeting a condition across their columns, e.g. that an order is delivered after it is ordered.
Rules like `end_date >= start_date` or `net_amount <= gross_amount` need no query written out, and a failed check
lists the values of the rows that don't meet them.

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
      - check_type: ConditionCheck
        table: orders
        name: delivery_after_order
        condition: delivered_at >= ordered_at
        columns: [delivered_at, ordered_at]
        lower_threshold: 0.999   # at most 0.1% of the day's orders delivered before they were ordered
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `name` | yes | the metric's name in the results (`METRIC_NAME`): letters, digits and underscores, not starting with a digit; not `data_exists` or `table_exists` (missing data) |
| `condition` | yes | a SQL boolean expression on a row's columns, in DuckDB's SQL; `{column:info.shop}` stands for a column as in a [`CustomSqlCheck`](custom_sql.md) |
| `columns` | no | the columns the condition reads: with a `database_accessor`, koality fetches them with the filters' columns (all columns by default); a failed check shows their values |
| `check_column` | no | only shown in the results (`COLUMN`, otherwise `*`); the condition doesn't use it |

Plus the [options every check has](index.md#options-of-every-check). `name`, `condition` and `check_column` are each
check's own: defaults don't set them for a `ConditionCheck`.

## Value

The share (0 to 1) of the day's rows meeting the condition. A row whose condition is NULL, e.g. because a column it
compares is NULL, doesn't meet it. The check passes if `lower_threshold <= value <= upper_threshold`.

With `columns`, a failed check lists the most frequent combinations of their values among the rows that don't meet
the condition, or among those that do if too many do ([diagnostics](../results.md#diagnostics)). A column named
`count` is shown as `count_1`, next to the rows' count.

## Generated SQL

The query koality runs for the example above, without a `database_accessor` (with one, on the fetched data):

```sql
SELECT
    CAST((
        SELECT AVG(IF(COALESCE((
            delivered_at >= ordered_at
        ), FALSE), 1, 0)) FROM "orders" WHERE
            CAST(order_date AS DATE) = DATE '2024-01-31'
    ) AS DOUBLE) AS delivery_after_order
```

## Pitfalls

- **NULLs don't meet the condition:** to let a missing delivery pass, say so:
  `delivered_at >= ordered_at OR delivered_at IS NULL`, and check the NULLs with a [`NullRatioCheck`](null_ratio.md).
- **DuckDB SQL:** the condition runs in DuckDB, also with a `database_accessor` (on the fetched data). It compares
  as DuckDB does, so `x > 5` of a `UNION` column orders its values by their members first, e.g. any text above any
  number, where a filter's `>` is an `ERROR`; compare one member, e.g. `union_extract(x, 'num') > 5`
  ([#924](https://github.com/ottogroup/koality/issues/924)).
- **`columns`:** with a `database_accessor`, a column the condition reads but `columns` doesn't list isn't fetched,
  and the check errors; name a nested field as `{column:info.shop}` (see [`CustomSqlCheck`](custom_sql.md)).
