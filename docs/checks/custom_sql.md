# CustomSqlCheck

The value of your own SQL query, for a metric no other check computes, e.g. the share of orders with a negative
revenue. The query runs on the check's table and filters, and its value is checked against the thresholds like any
other check's.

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
      - check_type: CustomSqlCheck
        table: orders
        name: negative_revenue_share
        sql: SELECT AVG(IF(revenue < 0, 1, 0)) FROM {table} {where}
        columns: [revenue]
        upper_threshold: 0.01   # at most 1% of the day's orders
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `name` | yes | the metric's name in the results (`METRIC_NAME`): letters, digits and underscores, not starting with a digit; not `data_exists` or `table_exists` (missing data) |
| `sql` | yes | a query returning one number; `{table}` (required) stands for the table, `{where}` for the WHERE clause of the check's filters, `{column:info.shop}` for a column as the data names it |
| `columns` | no | with a `database_accessor`, the columns the query reads, which koality fetches with the filters' columns; all columns by default |
| `check_column` | no | only shown in the results (`COLUMN`, otherwise `*`); the query doesn't use it |

Plus the [options every check has](index.md#options-of-every-check). `name`, `sql` and `check_column` are each
check's own: defaults don't set them for a `CustomSqlCheck`.

## Value

The single value the query returns, as a number (a boolean is 1 or 0). The check passes if
`lower_threshold <= value <= upper_threshold`; a query without a row gives NULL, which fails. A query that returns
more than one row or column, or text that isn't a number (text such as `'3'` is read as 3), errors (`ERROR`), as does any other error in it.

`{where}` is `WHERE` and the check's filters, or nothing without filters. As for every check, a table without rows for
the filters fails as missing data (`data_exists`) before the query runs; with
[`missing_data: pass`](index.md#missing-data), the query runs on no rows, and its value (e.g. a `COUNT(*)`'s 0) is
compared with the thresholds, while a NULL passes.

`{column:info.shop}` is a column, here the struct field `info.shop`, under the name the query reads it by. Without a
`database_accessor` that's `info.shop`; with one, it's the name the field was fetched under: `info_shop`, or
`info_shop_1` when the table has a column `info_shop` as well. A column named this way is fetched even if `columns`
doesn't list it, and a keyword is quoted (`{column:order}` is `"order"`). It is replaced in the SQL, not in a string
literal or a comment ([#426](https://github.com/ottogroup/koality/issues/426)).

## Generated SQL

The query koality runs for the example above, without a `database_accessor` (with one, `{table}` is the fetched data):

```sql
SELECT
    CAST((
        SELECT AVG(IF(revenue < 0, 1, 0)) FROM "orders" WHERE
            CAST(order_date AS DATE) = DATE '2024-01-31'
    ) AS DOUBLE) AS negative_revenue_share
```

## Pitfalls

- **DuckDB SQL:** the query runs in DuckDB, also with a `database_accessor` (on the fetched data), so it's DuckDB's
  SQL, not the source's.
- **All columns are fetched for every check of the table:** with a `database_accessor`, the table is fetched once for
  all its checks, so without `columns` the fetch reads every column; a column the source can't hand to DuckDB (e.g.
  a BigQuery `GEOGRAPHY`) then stops the fetch for all of them. Name the `columns` the query reads.
- **Only `{table}`:** with a `database_accessor`, only the check's table is fetched; a query that reads another table
  doesn't find it.
- **Your own conditions:** `{where}` may be empty, so don't append `AND ...` to it. Filter the filtered rows in a
  subquery instead: `SELECT COUNT(*) FROM (SELECT * FROM {table} {where}) WHERE status = 'cancelled'`.
- **The filters apply only through `{where}`:** a query without it reads all rows (of the fetched data, with a
  `database_accessor`: the rows of all checks of the table; if those can't be fetched together, a query with a
  `{table}` not filtered by `{where}` alone is an `ERROR`).
- **`columns`:** a column the query reads but `columns` doesn't list isn't fetched, and the query errors. Nested
  fields are fetched with underscores (`info.shop` as `info_shop`, or `info_shop_1` next to a column `info_shop`),
  so read them as `{column:info.shop}`: a query that writes `info_shop` reads the column of that name if the table
  has one.
- **`VARIANT` columns:** DuckDB rounds a `VARIANT`'s number to an integer to calculate with it, so `SUM(x)` of 9.5 is 10,
  and orders numbers by their types. Cast it in your query, e.g. `SUM(CAST(x AS DOUBLE))`
  ([#851](https://github.com/ottogroup/koality/issues/851)).
- **Numbers stored as text:** your query compares text as text, so `MAX(x)` of a text column picks `'9'` over `'100'`,
  which is then read as 9. Cast the column: `MAX(CAST(x AS DOUBLE))`
  ([#837](https://github.com/ottogroup/koality/issues/837)).
- **No diagnostics:** a failed check shows no offending values; a query that errors shows its error.
