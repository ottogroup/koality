# Identifier filters and naming

Koality supports an `identifier` filter type to mark the field that identifies data partitions, for example a shop or tenant. This page documents how to configure the identifier and how it appears in results.

## `identifier_format`

Set the global `identifier_format` in the `defaults` section of your YAML config. Options:

- `identifier` (default): result rows contain an `IDENTIFIER` column with the value formatted as `column=value` (e.g., `shop_code=EC0601`).
- `filter_name`: result rows use the filter name as the column header (e.g., `SHOP_ID`) and the cell contains the identifier value only.
- `column_name`: result rows use the database column name as the column header (e.g., `SHOP_CODE`) and the cell contains the identifier value only.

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

You may define an identifier-type filter in global `defaults` without specifying a concrete `column` or `value` when you only want to control the result column name. Example:

```yaml
defaults:
  identifier_format: filter_name
  filters:
    shop_id:
      type: identifier
```

In this example, `shop_id` acts as a hint: Koality will use `SHOP_ID` as the result column name but will not add a WHERE clause for it. Checks can still provide concrete `column`/`value` pairs at the bundle or check level when filtering by an identifier is required.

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

- When `identifier_format` is `filter_name` or `column_name`, Koality validates that identifier filters across checks are consistent (same filter name or same column name respectively).
- Identifier-type filters without a `column` or `value` are ignored when assembling WHERE clauses; they only affect naming. With `value: null` and `operator: "!="`, an identifier filter selects `IS NOT NULL`, as other filters do; its results are named so (e.g. `shop_code!=NULL`, or `!=NULL` with `identifier_format: filter_name` or `column_name`), not with the placeholder of a check over every row. Since `!=` asks for a condition, such a filter needs a `column`, also without a value.
