# Oracle

Two community extensions attach an Oracle database as a DuckDB catalog, and koality would read it through its default
backend: [`oracle_scanner`](https://duckdb.org/community_extensions/extensions/oracle_scanner), which speaks Oracle's
network protocol itself, and [`oracle`](https://duckdb.org/community_extensions/extensions/oracle), which loads Oracle
Instant Client (19c, 21c or 23ai) when it connects. **Neither is tested with koality:** the contract suite has no Oracle
backend yet ([#571](https://github.com/ottogroup/koality/issues/571)), so this page follows the extensions'
documentation, and the points below are where Oracle could give other values than DuckDB. Try a configuration with
`koality validate --connect` and `koality explain --connect`, and compare a few values with Oracle's own before
relying on it.

## Configuration

With `oracle_scanner` (no Oracle client needed):

```yaml
name: orders-dqm
extensions:
  - name: oracle_scanner  # installed and loaded before database_setup (`koality setup` installs it ahead of a run)
    repository: community
database_setup: |
  CREATE SECRET shop_db (
      TYPE oracle,
      DSN 'db.example.com:1521/ORCLPDB1',
      USER 'koality',
      PASSWORD '${ORACLE_PASSWORD}'
  );
  SET oracle_unconstrained_number = 'double';  -- a plain NUMBER as a number, not text (see below)
  SET oracle_aggregate_pushdown = false;      -- aggregates computed by DuckDB (see below)
  ATTACH 'shop_db' AS shop (TYPE oracle_scanner);  -- the secret's name
database_accessor: shop
defaults:
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: sales.orders   # schema.table; a table in the user's own schema can be named without it
    checks:
      - check_type: NullRatioCheck
        check_column: amount
        upper_threshold: 0.01
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

With `oracle` (Oracle Instant Client found through `OCI_LIB_DIR`, `ORACLE_HOME` or the library path), the
`database_setup` is:

```sql
CREATE SECRET shop_db (
    TYPE oracle,
    HOST 'db.example.com',
    PORT 1521,
    SERVICE 'ORCLPDB1',
    USER 'koality',
    PASSWORD '${ORACLE_PASSWORD}'
);
ATTACH '' AS shop (TYPE oracle, SECRET shop_db);
```

and `extensions` names `oracle` from the `community` repository. Load one of the two extensions, not both: each
registers the secret type `oracle`. Pass the password as a variable
(`-dsv ORACLE_PASSWORD="$ORACLE_PASSWORD"`), so it isn't stored in the configuration; koality masks variable values
in its messages. Both extensions also take a wallet, e.g. for Autonomous Database; see their documentation.

## Where values could differ

Koality computes its checks in DuckDB over the rows it reads, but the extensions push filters down to Oracle, and
Oracle's semantics differ from DuckDB's in ways that could change a value rather than fail:

- **Empty strings are NULL.** Oracle stores `''` as NULL, so a `NullRatioCheck` counts empty strings, and a filter
  `!= ''` (or another comparison with `''`) that reaches Oracle selects no rows, where DuckDB keeps every non-empty
  value. `oracle_scanner` says it pushes down only filters whose meaning is the same in Oracle.
- **Text comparisons.** A `CHAR(n)` column is blank-padded, and a session whose `NLS_COMP` is `LINGUISTIC` compares by
  `NLS_SORT`, e.g. case-insensitively, as a collation does: a pushed-down text filter could then select other rows than
  DuckDB would (as with SQL Server, [#526](https://github.com/ottogroup/koality/issues/526)).
- **Aggregates.** `oracle_scanner` computes `COUNT` (also some `COUNT(DISTINCT)`), `SUM`, `AVG`, `MIN` and `MAX` in
  Oracle by default (`oracle_aggregate_pushdown`), where they follow Oracle's comparisons. That covers the aggregates
  koality runs on the source itself: a `FreshnessCheck`'s `MAX`, a `DateGapCheck`'s rows per day, and every check's
  with `aggregate_at_source`. `SET oracle_aggregate_pushdown = false`, as above, keeps them DuckDB's.
- **Numbers.** A `NUMBER` without precision arrives as text in `oracle_scanner` (`oracle_unconstrained_number`, by
  default `'varchar'`), so e.g. a `SumCheck` or `MaxCheck` on it fails or compares text; set it to `'double'` or
  `'decimal(38, 10)'`. `oracle` reads it as a `DOUBLE` (`oracle_number_as`).
- **Times.** An Oracle `DATE` has a time of day; a `TIMESTAMP WITH LOCAL TIME ZONE` is shown in the session's time
  zone. koality's date filter compares a column's day in UTC.
- **Names.** Oracle upper-cases unquoted names (`ORDERS`, `ORDER_DATE`); DuckDB finds them case-insensitively.

## Results

Not tested either: a `result_table` or `keys_table` in Oracle would be created through the extension, and whether an
open threshold (infinity) can be stored depends on the type it creates for a `DOUBLE`. Until that's tested, write
results to another database, e.g. a DuckDB file attached in `database_setup` as `results_db`
(`result_table: results_db.main.dqm_results`).
