# SchemaCheck

Whether a table has the columns you expect, with the types you expect: the number of expected columns it lacks or has
with another type. It fails when an upstream change drops, renames or retypes a column, before the other checks
fail on its values.

```yaml
defaults:
  filters:
    partition_date:
      column: order_date
      value: "2024-01-31"   # only the result's date: the check reads no rows
      type: date
check_bundles:
  - name: orders
    checks:
      - check_type: SchemaCheck
        table: orders
        expected:
          order_id: BIGINT
          shop: VARCHAR
          revenue: DECIMAL(18,2)
          created_at: TIMESTAMP
        upper_threshold: 0   # every expected column, with its type
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `expected` | yes | each expected column with its type, as the database names it (see below) |
| `allow_extra_columns` | no | `false` to count each column of the table that isn't in `expected` (default `true`) |
| `forbidden` | no | columns the table must not have, each counted, e.g. `[email, "*_ssn"]`: `*` stands for any characters, `?` for one, ignoring case |

`check_column` isn't needed; set on the check, it is only shown in the results. Plus the
[options every check has](index.md#options-of-every-check).

## Value

The number of columns of `expected` that the table doesn't have, or has with another type; its other columns count
only with `allow_extra_columns: false` (each of them) or when `forbidden` names them. Named `schema_mismatches`. The
check passes if `lower_threshold <= value <= upper_threshold`, so `upper_threshold: 0` requires all of them, and no
other column (`allow_extra_columns: false`) or no forbidden one:

```yaml
      - check_type: SchemaCheck
        table: orders
        expected:
          order_id: BIGINT
          shop: VARCHAR
        allow_extra_columns: false   # exactly these columns: a new one fails the check
        upper_threshold: 0
      - check_type: SchemaCheck
        table: customers
        expected:
          customer_id: BIGINT
        forbidden: [email, "*_ssn"]  # other columns may come, but not these
        upper_threshold: 0
```

An expected column can't be forbidden by its name, and a name with wildcards doesn't count the expected columns it
matches (`*_ssn` and an expected `hashed_ssn`). With `allow_extra_columns: false`, a forbidden column is one of the unexpected
ones and counts once. A source's pseudo-columns (BigQuery's `_PARTITIONTIME`, `_PARTITIONDATE` and `_TABLE_SUFFIX`)
are neither unexpected nor forbidden.

Column names are compared ignoring case, types ignoring case and spaces (`decimal(18, 2)` is `DECIMAL(18,2)`). The
types are named as the source names them:

- **DuckDB and the databases it attaches** (DuckDB files, Postgres, SQLite, files, ...): DuckDB's names, as
  `DESCRIBE <table>` shows them, e.g. `VARCHAR`, `BIGINT`, `DECIMAL(18,2)`, `TIMESTAMP WITH TIME ZONE`,
  `STRUCT(shop VARCHAR, line INTEGER)` or `INTEGER[]`.
- **BigQuery:** BigQuery's names, as its `INFORMATION_SCHEMA.COLUMNS` has them, e.g. `STRING`, `INT64`,
  `NUMERIC(18, 2)` or `STRUCT<shop STRING>`.

A failed check lists the columns missing (without an actual type) or of another type, e.g.
`Columns missing or of another type (expected type, actual type): 'revenue' ('DECIMAL(18,2)', 'DOUBLE'),
'created_at' ('TIMESTAMP', NULL).` ([diagnostics](../results.md#diagnostics)). The columns that count though not
expected follow, by name, without an expected type: `... unexpected (expected type, actual type): ...,
'coupon_code' (NULL, 'VARCHAR').`

The check reads the table's columns, not its rows, so the filters only give the result its date and identifier, and a
day without rows isn't missing data. With a `database_accessor`, koality fetches only the table's column types from
the source (BigQuery's from `INFORMATION_SCHEMA`, without scanning the table), once for all schema checks of the table.

## Generated SQL

The query koality runs for the example above, without a `database_accessor` (with one, it reads the fetched column
types instead of `DESCRIBE`):

```sql
WITH
    expected (ordinal, column_name, column_type) AS (
        VALUES
        (0, 'order_id', 'BIGINT'),
        (1, 'shop', 'VARCHAR'),
        (2, 'revenue', 'DECIMAL(18,2)'),
        (3, 'created_at', 'TIMESTAMP')
    ),
    mismatches AS (
        SELECT
            expected.ordinal,
            expected.column_name,
            expected.column_type AS expected_type,
            actual.column_type AS actual_type
        FROM
            expected
        LEFT JOIN (DESCRIBE "orders") AS actual ON LOWER(actual.column_name) = LOWER(expected.column_name)
        WHERE
            actual.column_type IS NULL
        OR UPPER(REPLACE(actual.column_type, ' ', '')) <> UPPER(REPLACE(expected.column_type, ' ', ''))
    )
SELECT
    COUNT(*) AS schema_mismatches
FROM
    mismatches
```

## Pitfalls

- **Type names:** no aliases are resolved: `TEXT`, `INT` or `STRING` don't match DuckDB's `VARCHAR`, `INTEGER` and
  `VARCHAR`. Run `DESCRIBE` on the table (or let the check fail once and copy the actual types from its message).
- **Attached databases** report DuckDB's mapping of their types: a Postgres `text` column is `VARCHAR`; SQLite has
  few types, so an `INTEGER` column is `BIGINT`, and a `DATE`, `TIMESTAMP` or `DECIMAL` one `VARCHAR`.
- **Struct fields** aren't columns: expect the struct column with its whole type, e.g. `STRUCT(shop VARCHAR)`.
- **A missing table** fails as `table_exists` without a `database_accessor`; with one, it stops the run with an error,
  as for every check.
- **A dropped column that another check reads** stops the run with a `database_accessor`: fetching that check's
  table fails before any check runs, so the schema check reports nothing. `koality validate --connect` names the
  missing column.
- **Quoted parts of a type** are compared ignoring case and spaces too, e.g. `ENUM('ok', 'late')` matches
  `ENUM('OK','LATE')`.
- **YAML keys:** quote a column named like a YAML boolean or number, e.g. `"on": BOOLEAN` or `"1": VARCHAR`; unquoted,
  it is not a name.
- **Extra columns** pass unless `allow_extra_columns: false` or `forbidden` names them: by default the check doesn't
  fail on a column it doesn't expect.
