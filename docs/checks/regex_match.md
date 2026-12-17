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
| `regex_to_match` | one of the two | the pattern, in DuckDB's `regexp_matches` syntax (RE2) |
| `format` | one of the two | a [format](#formats) whose vetted pattern the values must match |

Plus the [options every check has](index.md#options-of-every-check).

## Formats

Instead of writing a pattern, name the format the values must have:

```yaml
      - check_type: RegexMatchCheck
        table: customers
        check_column: email
        format: email
        lower_threshold: 0.99
```

| `format` | Matches |
|---|---|
| `email` | an address like `jane.doe@example.com`: a local part of letters, digits and the other characters RFC 5322 allows unquoted (e.g. `+`, `_`, `'`), dots only between them, and a host name with at least one dot |
| `uuid` | 8-4-4-4-12 hexadecimal digits, any version, either case, without braces |
| `url` | an `http` or `https` URL with a host name (its last part not only digits) or IPv4 address, an optional port and the characters RFC 3986 allows after it |
| `ipv4` | four numbers from 0 to 255 without leading zeros, e.g. `192.168.0.1` |
| `ipv6` | an IPv6 address, also compressed (`::1`) or ending in an IPv4 address (`::ffff:192.168.0.1`), without a zone (`%eth0`) |
| `iso_date` | `YYYY-MM-DD`, a month from 01 to 12 and a day from 01 to 31 |
| `iso_timestamp` | `YYYY-MM-DD`, `T` or a space, `hh:mm`, optional `:ss` and fraction, then optionally `Z` or an offset like `+01:00`; `t` and `z` too, as RFC 3339 allows |

Each format is one anchored pattern (`koality.checks.REGEX_FORMATS`) that every source matches alike, also with
[`aggregate_at_source`](../configuration.md#computing-aggregates-at-the-source): DuckDB's and BigQuery's RE2 and
Snowflake's POSIX regular expressions. The metric is named `<column>_<format>_format_ratio` (e.g.
`email_email_format_ratio`), so it doesn't replace a `regex_to_match` check of the column.

## Value

Rows whose value matches ÷ all rows of the day, between 0 and 1. Named `<column>_regex_match_ratio` (with a
`format`, `<column>_<format>_format_ratio`). The check passes if `lower_threshold <= value <= upper_threshold`.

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
- The column must be text: for a UUID, DATE, TIMESTAMP or number column, set `cast: VARCHAR` to match its text as
  DuckDB writes it (e.g. a DATE as `2024-01-31`, a UUID in lower case), also with `aggregate_at_source`; without it,
  the check errors, naming the column's type and the cast. Its text isn't matched implicitly, as it differs by source
  and setting (e.g. a FLOAT64 `1.0` is `1` in BigQuery, a TIMESTAMPTZ follows the session's time zone)
  ([#592](https://github.com/ottogroup/koality/issues/592)).
- A format checks the form, not the meaning: `iso_date` matches `2024-02-30`, `email` an address nobody reads. To
  check that a text is a valid date, use a [`ConditionCheck`](condition.md) with `TRY_CAST(column AS DATE) IS NOT
  NULL`; for JSON, `json_valid(column)`.
