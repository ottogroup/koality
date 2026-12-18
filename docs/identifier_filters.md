# Identifier filters and naming

Koality supports an `identifier` filter type to mark the field that identifies data partitions, for example a shop or tenant. This page documents how to configure the identifier and how it appears in results.

## `identifier_format`

Set the global `identifier_format` in the `defaults` section of your YAML config. Options:

- `identifier` (default): result rows contain an `IDENTIFIER` column with the value formatted as `column=value` (e.g., `shop_code=EC0601`).
- `filter_name`: result rows use the filter name as the column header (e.g., `SHOP_ID`) and the cell contains the identifier value only.
- `column_name`: result rows use the database column name as the column header (e.g., `SHOP_CODE`) and the cell contains the identifier value only.

With `filter_name` or `column_name`, every check needs a filter with `type: identifier`, as its results are named in
that column; a check without one is a configuration error:

```text
Check 'DuplicateCheck' in bundle 'products' is missing an identifier filter. When identifier_format is 'column_name', every check must have a filter with type='identifier'.
```

A [naming-only identifier filter](#naming-only-identifier-filters) in the global `defaults` gives one to every check.

## Identifiers of other operators

An identifier filter with another `operator` than `=` selects other rows than `column = value`, so its results are named
with its operator. Symbolic operators (`!=`, `<`, `<=`, `>`, `>=`) are joined to the column and value, word operators
(`IN`, `NOT IN`, `LIKE`, `NOT LIKE`) are written with spaces, and a list as `(value, value)`, sorted and without
duplicates, so the same values in another order keep their name:

| Filter                                                  | `identifier`             | `filter_name` / `column_name` |
|---------------------------------------------------------|--------------------------|-------------------------------|
| `{column: shop, value: DE}`                             | `shop=DE`                | `DE`                          |
| `{column: shop, value: DE, operator: "!="}`             | `shop!=DE`               | `!=DE`                        |
| `{column: shop, value: null, operator: "!="}`           | `shop!=NULL`             | `!=NULL`                      |
| `{column: items, value: 3, operator: ">="}`             | `items>=3`               | `>=3`                         |
| `{column: shop, value: [DE, AT], operator: IN}`         | `shop IN (AT, DE)`       | `IN (AT, DE)`                 |
| `{column: shop, value: [DE, AT], operator: NOT IN}`     | `shop NOT IN (AT, DE)`   | `NOT IN (AT, DE)`             |
| `{column: shop, value: "D%", operator: LIKE}`           | `shop LIKE D%`           | `LIKE D%`                     |

Up to koality 1.1.0, such filters' results were named as if their operator were `=` (`shop=DE` for `shop != 'DE'`,
a list as `shop=['DE', 'AT']`): with their new identifiers, the history of their
[adaptive thresholds](checks/index.md#adaptive-thresholds) in `result_table` starts anew.

## Two-table checks

A check of two tables (`MatchRateCheck`, `ReconciliationCheck`, `RowDiffCheck`) is named after the identifier filter
that selects rows: the left table's, else the right table's, so a left table's filter that only names the results
(no value) doesn't name a check whose right table's filter selects `DE` as one of every shop (`ALL`). If both tables'
filters select rows, but other ones (another operator or value, not only another column), the result is named after
both, the left one's first: `shop_l=DE vs shop_r=AT` (`DE vs AT` with `filter_name` or `column_name`).

## Naming-only identifier filters

With `identifier_format: filter_name` or `column_name`, you may define an identifier-type filter in global `defaults` without specifying a concrete `column` or `value` when you only want to control the result column name. With the default `identifier_format: identifier`, an identifier filter without a value is a configuration error (`Filter 'shop_id' in check 'CountCheck' (bundle 'orders') is missing a value`). Example:

```yaml
defaults:
  identifier_format: filter_name
  filters:
    shop_id:
      type: identifier
```

In this example, `shop_id` acts as a hint: Koality will use `SHOP_ID` as the result column name but will not add a WHERE clause for it. The results of a check without a value of it are named with the [identifier placeholder](identifier_placeholder.md) (`ALL` by default). Checks can still provide concrete `column`/`value` pairs at the bundle or check level when filtering by an identifier is required. With `column_name`, the filter's `column` names the result column; without one, the results are in an `IDENTIFIER` column.

## A result per value: `each`

An identifier filter with a list gives one result over the rows of all its values, under a combined identifier. With
`each: true`, the check gives a result per value instead, as if it were written once per value, with that value alone
(operator `=`) as its identifier:

```yaml
defaults:
  filters:
    shop_id:
      column: shop
      type: identifier
      each: true
      value: [EC0601, EC0602, EC0603]

check_bundles:
  - name: sales_checks
    defaults:
      table: analytics.sales
    checks:
      - check_type: NullRatioCheck
        check_column: revenue
        upper_threshold: 0.05
```

The bundle's check gives three results, `shop=EC0601`, `shop=EC0602` and `shop=EC0603`, each compared to the thresholds
on its shop's rows alone. Each is an ordinary result: its own row in `result_table` (and `keys_table`), its own
[`adaptive_thresholds`](checks/index.md#adaptive-thresholds) history, its own line in failure messages and alerts. A
listed value without rows has missing data (`data_exists`, or as its [`missing_data`](checks/index.md#missing-data)
says), which, as all missing data of a table and date, shares one `data_exists` row in `result_table` with the other
identifiers without data (e.g. `shop=EC0602, shop=EC0603`, see
[The result table](results.md#the-result-table)); the report has a record per value. The checks read one fetch of their table, as checks differing in their identifier filter's value do; with
`aggregate_at_source`, their aggregates are one query with a row per value. A `FreshnessCheck` or `DateGapCheck`, and a
two-table check's table in another database, still query the source once per value.

- `each` sits on the identifier filter, so one line in the `defaults` (global or a bundle's) gives every check a
  result per value. A check sets `each: false` (or leaves the filter out with `drop_filters`) to keep one result.
- The value is a list (operator `=` or `IN`), or a single value, e.g. from `-o filters.shop_id=EC0601`, for one result.
  `-o` lists values as YAML does, `-o 'filters.shop_id=[EC0601, EC0602]'`; `-o filters.shop_id=EC0601,EC0602` is an
  error, as a comma may also be part of a value ([#763](https://github.com/ottogroup/koality/issues/763)).
  A value listed twice gives one result; two values named alike (e.g. `1` and `"1"`) are an error.
- With `aggregate_at_source`, where a source takes two values as one (e.g. `"1"` and `"01"` of a number column, whose
  rows the `GROUP BY` gives the first), or the values' rows can't be counted by value though they can all together (e.g.
  a value the column can't be compared with), each value's aggregates are computed in a query of its own; after a few
  failing values (twice the halvings of their number), the others' checks fetch rows, as do all if no rows can be
  counted (e.g. the source is gone). `koality explain` shows (and estimates the cost of) the one query.
- In reports, the results of one check keep its `bundle` and `index`; their `identifier` tells them apart.
  `koality explain` lists a check per value, and `--bundle`, `--check-type`, `--tag` and `--from/--to` take all of a
  check's values.
- A two-table check (e.g. `MatchRateCheck`) takes `each` on its shared `filters`; a table's own filter of that name
  (e.g. its own `column`) gets each value too, so it can't set a value (or `each`) of its own. A `SchemaCheck`, which
  reads no rows, doesn't take `each`: under defaults with `each`, it sets `each: false`.
- A list can't hold `null`; `value: "*"` (below) gives NULL a result of its own.

## A result per distinct value: `each` with `value: "*"`

With `value: "*"` instead of a list, the check gives a result per distinct value of the column in the rows of the
checked day, found as the check runs, so a new shop is checked from its first day:

```yaml
defaults:
  filters:
    shop_id:
      column: shop
      type: identifier
      each: true
      value: "*"
      max_identifiers: 100  # the default
```

Each value's result is as if the value were listed (`shop=EC0601`, its own `result_table` row, `adaptive_thresholds`
history and alert line). NULL is a value of its own, named `shop=NULL` and selecting `shop IS NULL`.

- **The values** are those of the rows the check reads on its day, with its other filters: of a check of a window
  (e.g. `window_days`, a `RelCountChangeCheck`), its date filter's day. A value without rows that day (a shop that
  stopped) has no result; a `ValueSetCheck` with `set_in_values`, or a listed `each`, covers it. A day without any rows
  gives the check's one result of missing data (named `shop=*`), as a check over every row would. With
  `koality run --from/--to`, each day finds its own values.
- **`max_identifiers`** (default 100) caps the values: with more, the check gives one `ERROR` result (`shop=*`) that
  says how many there are (counted by one more query, at the source with `aggregate_at_source`), not a result each.
  Raise it, or list the values. Other filters ignore it (e.g. a check's own list under defaults with it).
- **Where the values come from:** with a `database_accessor`, from the fetched rows (`SELECT DISTINCT` in DuckDB,
  no other query at the source); without one, from the table itself. With `aggregate_at_source`, the aggregates are
  one query with a row per value (`GROUP BY` the column, at most `max_identifiers` and one more rows), whose rows give
  the values. Where the source would group the column's values otherwise than DuckDB (a text column at a source with a
  collation, e.g. SQL Server, MySQL, a Postgres `citext`, a BigQuery `COLLATE 'und:ci'` or a Snowflake `COLLATE 'en-ci'`; a Postgres `real`; or a source counting distinct values
  otherwise), and for a check of a window of days,
  the rows are fetched instead. `koality explain` shows the query of the values.
- **A two-table check** takes the values of its left table, whose day it checks; a value of its right table alone
  (e.g. a dimension table's every shop) has no result. A `FreshnessCheck` or `DateGapCheck` (which read their source
  query's result, not rows) and a two-table check with a table in another database (`left_accessor`,
  `right_accessor`) take only listed values.
- **Names:** values are named by their text (a DECIMAL `1.50` as the number `shop=1.5` where a float keeps it). Two values named alike (a text
  `"NULL"` and NULL) can't be told apart: the second is an `ERROR`; so is a value whose result would share its key with
  another check measuring otherwise (see [#240](https://github.com/ottogroup/koality/issues/240)), and a value `"*"`,
  which names every value. A column whose values' text doesn't select them (a BLOB, INTERVAL or nanosecond timestamp)
  or depends on the time zone (a TIMESTAMPTZ) gives the check one `ERROR`: list its values.
- The check runs in `CheckExecutor` (e.g. `koality run`), which makes a check per value; created on its own
  (`create_checks`), it refuses to run.
- **`koality validate --connect`** binds the query of the values (or of the aggregates at the source), so a misspelled
  column is found without reading data.

## Examples

### Filter name as the result column, values per check

Use the filter name as the result column name, and set the values per check:

```yaml
defaults:
  identifier_format: filter_name
  filters:
    shop_id:
      type: identifier

check_bundles:
  - name: sales_checks
    defaults:
      table: analytics.sales
      lower_threshold: 1
    checks:
      - check_type: CountCheck
        check_column: "*"
        filters:
          shop_id:
            column: shop_code
            value: EC0601
      - check_type: CountCheck
        check_column: "*"
        filters:
          shop_id:
            column: shop_code
            value: EC0602
```

### Column name as the result column, value in defaults

Use the column name as the result column name, and supply the value in `defaults`:

```yaml
defaults:
  identifier_format: column_name
  filters:
    shop_id:
      column: shop_code
      value: EC0601
      type: identifier
```

## Notes

- When `identifier_format` is `filter_name` or `column_name`, Koality validates that every check has an identifier filter and that identifier filters across checks are consistent (same filter name or same column name respectively).
- Identifier-type filters without a `column` or `value` are ignored when assembling WHERE clauses; they only affect naming, and are allowed only with `identifier_format: filter_name` or `column_name`. With `value: null` and `operator: "!="`, an identifier filter selects `IS NOT NULL`, as other filters do; its results are named so (e.g. `shop_code!=NULL`, or `!=NULL` with `identifier_format: filter_name` or `column_name`), not with the placeholder of a check over every row. Since `!=` asks for a condition, such a filter needs a `column`, also without a value.
