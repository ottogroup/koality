# RegexMatchCheck

The share of values matching a regular expression.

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
      - check_type: RegexMatchCheck
        table: orders
        check_column: order_code
        regex_to_match: "^ORD-[0-9]{8}$"
        lower_threshold: 0.99
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values are matched |
| `regex_to_match` | yes | the pattern, in DuckDB's `regexp_matches` syntax (RE2) |

Plus the [options every check has](index.md#options-of-every-check).

## Value

Rows whose value matches ÷ all rows of the day, between 0 and 1. Named `<column>_regex_match_ratio`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`):

```sql
SELECT
    AVG(IF(regexp_matches(order_code, '^ORD-[0-9]{8}$'), 1, 0)) AS order_code_regex_match_ratio
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- `regexp_matches` finds the pattern anywhere in the value: anchor it with `^…$` to match whole values.
- A NULL value doesn't match, so NULLs lower the ratio; check them with a `NullRatioCheck` instead.
- In YAML, write the pattern in double quotes and escape backslashes (`"\\d"`), or use single quotes (`'\d'`).
