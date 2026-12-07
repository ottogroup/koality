# ReconciliationCheck

The difference of an aggregate between two tables, e.g. whether a load's target has the same number of rows or the
same sum of an amount as its source, per day.

```yaml
defaults:
  filters:
    partition_date:
      column: order_date
      value: "2024-01-31"
      type: date
check_bundles:
  - name: loads
    checks:
      - check_type: ReconciliationCheck
        left_table: staging_orders   # e.g. the source
        right_table: orders          # e.g. the target
        name: orders_amount_difference
        aggregate: SUM(amount)
        lower_threshold: -0.001      # at most 0.1% less
        upper_threshold: 0.001       # or more in the target
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `left_table`, `right_table` | yes | the tables compared, e.g. the source and the target; they may be the same table with other filters |
| `name` | yes | the metric's name in the results (`METRIC_NAME`): letters, digits and underscores, not starting with a digit; not `data_exists` or `table_exists` (missing data) |
| `aggregate` | yes | a SQL aggregate of a table's rows, in DuckDB's SQL, e.g. `COUNT(*)`, `SUM(amount)` or `COUNT(DISTINCT order_id)`; `{column:info.shop}` stands for a column as in a [`CustomSqlCheck`](custom_sql.md) |
| `aggregate_right` | no | the right table's aggregate, if it differs, e.g. `SUM(revenue)` for other column names; `aggregate` by default |
| `difference` | no | `relative` (default): `(right - left) / left`; `absolute`: `right - left` |
| `filters_left`, `filters_right` | no | filters of one table only, each merged into the shared filter of its name, as in a [`MatchRateCheck`](matchrate.md#pitfalls) |
| `columns_left`, `columns_right` | no | with a `database_accessor`, the columns each table's aggregate reads, which koality fetches with the filters' columns; all columns by default |
| `check_column` | no | only shown in the results (`COLUMN`, otherwise `*`); the aggregates don't use it |

Plus the [options every check has](index.md#options-of-every-check). `name`, `aggregate`, `aggregate_right` and
`check_column` are each check's own: defaults don't set them for a `ReconciliationCheck`.

## Value

The difference of the right table's aggregate from the left one's, each over its table's rows (those of the shared
and its own filters). Relative, it's 0 when both are 0, and NULL when only the left one is, which fails; a NULL
aggregate (e.g. the `SUM` of no values) also gives NULL. The check passes if
`lower_threshold <= value <= upper_threshold`. In the results, `TABLE` is `<left_table>_VS_<right_table>`, and the
checked day and identifier are the left table's (else the right table's), as in a `MatchRateCheck`. A table without
rows for its filters fails as missing data (`data_exists`).

A failed check lists both aggregates ([diagnostics](../results.md#diagnostics)).

## Generated SQL

The query koality runs for the example above, without a `database_accessor` (with one, on the fetched data):

```sql
WITH
    lefty AS (
        SELECT (
            SELECT
                CAST((
                    SUM(amount)
                ) AS DOUBLE)
            FROM
                "staging_orders"
            WHERE
                CAST(order_date AS DATE) = DATE '2024-01-31'
        ) AS koality_value
    ),
    righty AS (
        SELECT (
            SELECT
                CAST((
                    SUM(amount)
                ) AS DOUBLE)
            FROM
                "orders"
            WHERE
                CAST(order_date AS DATE) = DATE '2024-01-31'
        ) AS koality_value
    )
SELECT
    CASE
        WHEN lefty.koality_value = 0 THEN IF(righty.koality_value = 0, 0.0, NULL)
        ELSE (righty.koality_value - lefty.koality_value) / lefty.koality_value
    END AS orders_amount_difference
FROM
    lefty, righty
```

## Pitfalls

- **One source:** both tables are read through the configuration's `database_accessor`; comparing tables in
  different attached databases is [#370](https://github.com/ottogroup/koality/issues/370).
- **All columns are fetched without `columns_left`/`columns_right`:** with a `database_accessor`, a table is fetched
  once for all its checks, so name the columns the aggregates read.
- **A sign:** the difference is the right table's from the left one's; a target with fewer rows than its source gives
  a negative value, so a `lower_threshold` catches missing rows.
