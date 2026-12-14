# Identifier placeholder

With `identifier_format: filter_name` or `column_name`, an identifier-type filter (`type: identifier`) may leave out
its value (or set it to `null`) to only name the results (a
[naming-only identifier filter](identifier_filters.md#naming-only-identifier-filters)). Koality then names the results
of the checks with that filter with a configurable placeholder string, in the result column named after the filter
(`filter_name`) or its column (`column_name`), and in the log messages. This avoids `None` or empty identifiers in
persisted results and monitoring UIs. With `operator: "!="`, a filter without a value selects `IS NOT NULL` and is
named so (e.g. `!=NULL`), not with the placeholder.

The placeholder isn't used with the default `identifier_format: identifier`: there, an identifier filter without a
value is a configuration error (`Filter 'shop_id' in check 'CountCheck' (bundle 'orders') is missing a value`), and the
results of a check without an identifier filter are always named `ALL` in the `IDENTIFIER` column.

## Configuration

Set the placeholder with `defaults.identifier_placeholder`. It is a run-level setting, so it is only allowed in the
top-level `defaults`; setting it in a bundle's `defaults` or on a check is a validation error.

If not set, the placeholder defaults to `ALL`.

## Example

```yaml
defaults:
  identifier_format: filter_name
  identifier_placeholder: UNKNOWN
  filters:
    shop_id:
      column: shop_code
      type: identifier
      value: null

check_bundles:
  - name: orders
    defaults:
      table: orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
        filters:
          shop_id:
            value: SHOP01
```

Result: the first check counts all rows and is named `UNKNOWN` in the result column `SHOP_ID`; the second counts the
rows of `shop_code = 'SHOP01'` and is named `SHOP01`.

## Notes

- The placeholder is only applied for naming/logging and does not produce a WHERE clause when the identifier filter lacks a `value`.
- With `filter_name` or `column_name`, every check needs an identifier filter: a naming-only one in the `defaults`, as above, gives it to every check (see [Identifier Format](configuration.md#identifier-format)).
- Use a descriptive placeholder (e.g., `ALL`, `UNKNOWN`, `ALL_SHOPS`) to make results easier to interpret in dashboards and logs.
