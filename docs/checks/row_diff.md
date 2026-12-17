# RowDiffCheck

The share of keys whose rows differ between two tables, e.g. whether a migrated or loaded table has the same values
as its source, row by row. A [`MatchRateCheck`](matchrate.md) says whether a key exists in the other table, a
[`ReconciliationCheck`](reconciliation.md) whether a total agrees; neither finds rows that exist in both with other
values, e.g. errors that cancel out in a sum, a wrong column mapping or a truncated value.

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
      - check_type: RowDiffCheck
        left_table: staging_orders   # e.g. the source
        right_table: orders          # e.g. the target
        join_columns: [order_id]
        compare_columns: [status, amount]
        upper_threshold: 0           # no key may differ
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `left_table`, `right_table` | yes | the tables compared, e.g. the source and the target; they may be the same table with other filters |
| `join_columns` | yes | the columns identifying a row, in both tables, e.g. `[order_id]` or `[shop, sku]` |
| `compare_columns` | yes | the columns compared, in both tables; not a join column |
| `count_missing` | no | `true`: a key in only one of the tables counts, as differing; `false` (default): only the keys in both count, as a `MatchRateCheck` counts the others |
| `filters_left`, `filters_right` | no | filters of one table only, each merged into the shared filter of its name, as in a [`MatchRateCheck`](matchrate.md#pitfalls) |
| `left_accessor`, `right_accessor` | no | the attached database a table is read from, if not the configuration's `database_accessor` ([below](#tables-in-two-databases)); `""` for a table in DuckDB itself |
| `check_column` | no | only shown in the results (`COLUMN`, otherwise `*`); the check doesn't use it |

Plus the [options every check has](index.md#options-of-every-check). `check_column` is each check's own: defaults
don't set it for a `RowDiffCheck`.

## Value

Each table's rows (those of the shared and its own filters) are joined on `join_columns`; a key differs if its rows
differ in a column of `compare_columns`. Values are compared NULL-safe (`IS DISTINCT FROM`), so a NULL equals a NULL
but not a value. The value is the share of differing keys among the keys in both tables (with `count_missing`, among
the keys of either table), between 0 and 1, named `row_diff_ratio`; without such a key (nothing compared), it's NULL,
which fails. It isn't rounded, so a single differing key of millions still crosses an `upper_threshold` of 0. The
check passes if `lower_threshold <= value <= upper_threshold`. In the results, `TABLE` is
`<left_table>_VS_<right_table>`, the checked day is the left table's (else the right table's), and the identifier that
of the table whose identifier filter selects rows, as in a `MatchRateCheck`. A table without rows for its filters
fails as missing data (`data_exists`).

A failed check lists the first differing keys, NULL first, with the columns that differ (or `only in the left table`,
`only in the right table`) in its [diagnostics](../results.md#diagnostics), and with
[`keys_table`](../results.md#the-keys-table) appends all of them (up to `keys_limit`) there, its join columns as their
keys, without `diagnostics.key_columns` (a join column `count` as `count_1`, as in the diagnostics); with
`diagnostics: false`, it collects none.

## Generated SQL

The query koality runs for the example above, without a `database_accessor` (with one, on the fetched data):

```sql
WITH
    lefty AS (
        SELECT
            order_id AS koality_key_0,
            status AS koality_value_0,
            amount AS koality_value_1,
            TRUE AS koality_in_left,
            ROW_NUMBER() OVER () AS koality_row
        FROM
            "staging_orders"
        WHERE
            CAST(order_date AS DATE) = DATE '2024-01-31'
    ),
    righty AS (
        SELECT
            order_id AS koality_key_0,
            status AS koality_value_0,
            amount AS koality_value_1,
            TRUE AS koality_in_right,
            ROW_NUMBER() OVER () AS koality_row
        FROM
            "orders"
        WHERE
            CAST(order_date AS DATE) = DATE '2024-01-31'
    ),
    pairs AS (
        SELECT
            COALESCE(lefty.koality_key_0, righty.koality_key_0) AS koality_key_0,
            IF(COALESCE(lefty.koality_key_0, righty.koality_key_0) IS NULL, COALESCE(lefty.koality_row, -righty.koality_row), NULL) AS koality_null_key,
            lefty.koality_in_left IS NOT NULL AS koality_in_left,
            righty.koality_in_right IS NOT NULL AS koality_in_right,
            lefty.koality_in_left IS NOT NULL AND righty.koality_in_right IS NOT NULL AS koality_matched,
            koality_matched AND lefty.koality_value_0 IS DISTINCT FROM righty.koality_value_0 AS koality_differs_0,
            koality_matched AND lefty.koality_value_1 IS DISTINCT FROM righty.koality_value_1 AS koality_differs_1
        FROM
            lefty
        FULL OUTER JOIN
            righty
        ON
            lefty.koality_key_0 = righty.koality_key_0
    ),
    keys AS (
        SELECT
            koality_key_0,
            koality_null_key,
            BOOL_OR(koality_in_left) AS koality_in_left,
            BOOL_OR(koality_in_right) AS koality_in_right,
            BOOL_OR(koality_matched) AS koality_in_both,
            BOOL_OR(koality_differs_0) AS koality_differs_0,
            BOOL_OR(koality_differs_1) AS koality_differs_1
        FROM
            pairs
        GROUP BY
            koality_key_0, koality_null_key
    )
SELECT
    COUNTIF(koality_differs_0 OR koality_differs_1) * 1e0 / NULLIF(COUNTIF(koality_in_both), 0) AS row_diff_ratio
FROM
    keys
```

## Tables in two databases

To compare a migrated table with its source in another system, attach both in `database_setup` and name the other
table's database in `left_accessor` or `right_accessor`, as for a
[`ReconciliationCheck`](reconciliation.md#tables-in-two-databases). That table's join and compared columns of its
filters' rows are read there, in that database's SQL (e.g. BigQuery's), and staged in memory; the table in the
configuration's `database_accessor` is read as usual. Unlike a `ReconciliationCheck`'s aggregate, these are the rows
themselves, one per key, so filter them to a day or a partition. Where that database compares text by a collation
(SQL Server), a filter on a text value is applied in DuckDB on the rows read there
([#528](https://github.com/ottogroup/koality/issues/528)).

```yaml
database_setup: |
  ATTACH 'host=pg dbname=shop user=koality' AS pg (TYPE postgres, READ_ONLY);
  ATTACH 'project=my-project' AS bq (TYPE bigquery, READ_ONLY);
database_accessor: bq
check_bundles:
  - name: migration
    checks:
      - check_type: RowDiffCheck
        left_table: public.orders   # the source, in Postgres
        left_accessor: pg
        right_table: mart.orders    # the target, in BigQuery
        join_columns: [order_id]
        compare_columns: [status, amount]
        filters_left:
          day: {column: order_date, value: "2024-01-31", type: date}
        filters_right:
          day: {column: _PARTITIONDATE, value: "2024-01-31", type: date}
        upper_threshold: 0
```

A table missing there stops the run, as for a table whose rows are fetched; an error of the query or the data (e.g.
a column it lacks in a filter) is the check's error (`ERROR`), another (e.g. a lost connection, but at BigQuery,
Snowflake or Redshift, whose errors don't tell) stops the run
([#767](https://github.com/ottogroup/koality/issues/767)). `koality explain` shows the query, and
`koality validate --connect` binds the query in its database.

## Pitfalls

- **A key identifies a row:** a key with several rows in a table differs unless each of them equals each of the
  other table's, so a duplicated key with different rows differs; a [`DuplicateCheck`](duplicate.md) with
  `check_columns` finds such keys. Each of a key's rows is paired with each of the other table's, so join columns
  that aren't a key (e.g. a date of many rows) make very many pairs and a slow query. A key with a NULL in it matches no row: each row with one is a key of its own, in
  only one table, so it's only counted with `count_missing`.
- **The same names in both tables:** `join_columns` and `compare_columns` name the columns of both tables; to compare
  differently named or typed columns, compare a view that renames or casts them.
- **Types:** columns of different types are compared by value, by the rule for
  [a value and a column of another type](../configuration.md#comparing-a-value-with-a-column-of-another-type): text and a
  number as numbers (an error, `ERROR`, for text that isn't a number), so `'10.4'` differs from 10, and text and a day or
  timestamp as points in time. A join column of two such types is listed as text in the diagnostics and `keys_table`. A
  `DOUBLE` that differs in its last digit differs.
