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
| `difference` | no | `relative` (default): `(right - left) / ABS(left)`; `absolute`: `right - left` |
| `filters_left`, `filters_right` | no | filters of one table only, each merged into the shared filter of its name, as in a [`MatchRateCheck`](matchrate.md#pitfalls) |
| `columns_left`, `columns_right` | no | with a `database_accessor` (or a side in SQL Server with a text filter, [below](#tables-in-two-databases)), the columns each table's aggregate reads, which koality fetches with the filters' columns; all columns by default |
| `left_accessor`, `right_accessor` | no | the attached database a table is read from, if not the configuration's `database_accessor` ([below](#tables-in-two-databases)); `""` for a table in DuckDB itself |
| `check_column` | no | only shown in the results (`COLUMN`, otherwise `*`); the aggregates don't use it |

Plus the [options every check has](index.md#options-of-every-check). `name`, `aggregate`, `aggregate_right` and
`check_column` are each check's own: defaults don't set them for a `ReconciliationCheck`.

## Value

The difference of the right table's aggregate from the left one's, each over its table's rows (those of the shared
and its own filters). Relative, it's divided by the left one's absolute value, so a right aggregate below the left
one is negative also from a negative left one (e.g. a `SUM` of refunds); it's 0 when both are 0, and NULL when only
the left one is, which fails; a NULL aggregate (e.g. the `SUM` of no values) also gives NULL. If an aggregate is a
`DOUBLE` or `FLOAT` (e.g. a `SUM` of DOUBLEs), a relative difference up to 1e-12 of the larger aggregate is 0, as
floating-point error; that of exact aggregates (e.g. a `COUNT` or a `SUM` of DECIMALs) is as it is
([#644](https://github.com/ottogroup/koality/issues/644)). The check passes if
`lower_threshold <= value <= upper_threshold`. In the results, `TABLE` is `<left_table>_VS_<right_table>`, the
checked day is the left table's (else the right table's), and the identifier that of the table whose identifier filter
selects rows, as in a `MatchRateCheck`. A table without rows for its filters fails as missing data (`data_exists`).

A failed check lists both aggregates ([diagnostics](../results.md#diagnostics)), in the failure message with all
the digits that tell them apart (e.g. `0.6000000000000001 (0.6)`).

## Generated SQL

The query koality runs for the example above, without a `database_accessor` (with one, on the fetched data):

```sql
WITH
    lefty AS (
        SELECT
            CAST(koality_value AS DOUBLE) AS koality_value,
            typeof(koality_value) IN ('DOUBLE', 'FLOAT') AS koality_inexact
        FROM (
            SELECT (
                SELECT
                    (
                        SUM(amount)
                    )
                FROM
                    "staging_orders"
                WHERE
                    CAST(order_date AS DATE) = DATE '2024-01-31'
            ) AS koality_value
        )
    ),
    righty AS (
        SELECT
            CAST(koality_value AS DOUBLE) AS koality_value,
            typeof(koality_value) IN ('DOUBLE', 'FLOAT') AS koality_inexact
        FROM (
            SELECT (
                SELECT
                    (
                        SUM(amount)
                    )
                FROM
                    "orders"
                WHERE
                    CAST(order_date AS DATE) = DATE '2024-01-31'
            ) AS koality_value
        )
    )
SELECT
    CASE
        WHEN lefty.koality_value = 0 THEN IF(righty.koality_value = 0, 0.0, NULL)
        WHEN (lefty.koality_inexact OR righty.koality_inexact)
            AND isfinite(lefty.koality_value) AND isfinite(righty.koality_value)
            AND ABS(righty.koality_value - lefty.koality_value)
            <= 1e-12 * GREATEST(ABS(lefty.koality_value), ABS(righty.koality_value))
            THEN 0.0
        ELSE (righty.koality_value - lefty.koality_value) / ABS(lefty.koality_value)
    END AS orders_amount_difference
FROM
    lefty, righty
```

## Tables in two databases

To compare a load's target with its source in another system, attach both in `database_setup` and name the other
table's database in `left_accessor` or `right_accessor`. Its aggregate is computed there, in that database's SQL (e.g.
BigQuery's), and its rows are never fetched; the table in the configuration's `database_accessor` is read as usual.

```yaml
database_setup: |
  ATTACH 'host=pg dbname=shop user=koality' AS pg (TYPE postgres, READ_ONLY);
  ATTACH 'project=my-project' AS bq (TYPE bigquery, READ_ONLY);
database_accessor: bq
check_bundles:
  - name: loads
    checks:
      - check_type: ReconciliationCheck
        left_table: public.orders   # the source, in Postgres
        left_accessor: pg
        right_table: mart.orders    # the target, in BigQuery
        name: orders_amount_difference
        aggregate: SUM(amount)
        filters_left:
          day: {column: order_date, value: "2024-01-31", type: date}
        filters_right:
          day: {column: _PARTITIONDATE, value: "2024-01-31", type: date}
        lower_threshold: -0.001
        upper_threshold: 0.001
```

`COUNT(*)`, `SUM(x)` and `COUNT(DISTINCT x)` are written alike in most databases; use `aggregate_right` where the
right table's needs another. An aggregate that database can't run (e.g. a function it lacks) is the check's error
(`ERROR`); a table missing there stops the run, as for a table whose rows are fetched. `koality explain` shows the
query, and `koality validate --connect` binds it in its database
([#370](https://github.com/ottogroup/koality/issues/370), [#650](https://github.com/ottogroup/koality/issues/650)).

A database DuckDB attaches as a catalog (e.g. SQL Server or Postgres) is queried in DuckDB's SQL, which its extension
translates. Where it compares text by a collation (SQL Server, see its
[page](../databases/sqlserver.md#what-sql-server-runs)), a side with a filter on a text value is computed in DuckDB
instead, on its rows fetched from there: its `columns_left` or `columns_right` and the filters' columns, all columns
without them. Its aggregate may then qualify a column with the table's name (`orders.amount`), not with its schema
([#528](https://github.com/ottogroup/koality/issues/528)). So too a side in BigQuery or Snowflake with a filter those
apply otherwise than DuckDB: a text filter with `!=`, `NOT IN`, `NOT LIKE`, `<`, `<=`, `>` or `>=` (BigQuery: on a
collated column; Snowflake: on a text column), or in BigQuery `>`/`>=` a number on a `FLOAT64` column
([#754](https://github.com/ottogroup/koality/issues/754), [#756](https://github.com/ottogroup/koality/issues/756)).
Its aggregate then runs in DuckDB, so write it in SQL DuckDB runs too (e.g. `SUM(CASE WHEN ...)`, not `IFF` or
`COUNTIF`).

## Pitfalls

- **Large integers:** both aggregates are compared as DOUBLEs, which hold integers exactly only up to 2^53
  (9007199254740992): two sums above it that differ by less than their precision (e.g. of large keys or hashes) have
  a difference of 0. Reconcile such checksums with a `CustomSqlCheck` that compares them in their own type.
- **Floating-point sums:** a `SUM` or `AVG` of DOUBLEs depends on the rows' order, so the same values in both tables
  can give aggregates that differ in their last digits (e.g. 0.6000000000000001 and 0.6). The relative difference
  of DOUBLEs leaves that out (up to 1e-12); the absolute one doesn't, so give it a tolerance (e.g.
  `lower_threshold: -0.000001`, `upper_threshold: 0.000001`) rather than thresholds of 0, or sum a `DECIMAL` column
  ([#644](https://github.com/ottogroup/koality/issues/644)). The 1e-12 is of the aggregates, not of the summed
  values: sums of many signed amounts that (nearly) cancel can differ by more
  ([#676](https://github.com/ottogroup/koality/issues/676)).
- **All columns are fetched without `columns_left`/`columns_right`:** with a `database_accessor`, a table is fetched
  once for all its checks, so name the columns the aggregates read.
- **A sign:** the difference is the right table's from the left one's; a target with fewer rows than its source gives
  a negative value, so a `lower_threshold` catches missing rows.
