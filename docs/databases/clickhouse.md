# ClickHouse

Koality checks tables in ClickHouse (a server or ClickHouse Cloud) through the community
[`clickhouse_scanner` extension](https://duckdb.org/community_extensions/extensions/clickhouse_scanner), which
attaches a ClickHouse server as a DuckDB catalog over ClickHouse's native protocol. It reads them as koality's default
backend does, and CI runs every check type against ClickHouse 25.8 (the contract suite against emulated services),
including writing results and failing keys to it. ClickHouse Cloud isn't tested.

## Configuration

```yaml
name: events-dqm
extensions:
  - name: clickhouse_scanner  # installed and loaded before database_setup (`koality setup` installs it ahead of a run)
    repository: community
database_setup: |
  CREATE SECRET events_db (
      TYPE clickhouse,
      HOST 'clickhouse.example.com',
      PORT 9000,                -- the native protocol's port
      DATABASE 'events',        -- the database of tables named without one
      USER 'koality',
      PASSWORD '${CLICKHOUSE_PASSWORD}'
  );
  ATTACH '' AS ch (TYPE clickhouse, SECRET events_db);
database_accessor: ch     # the name the server is attached as
defaults:
  result_table: dqm.results
  filters:
    partition_date:
      column: event_date
      value: yesterday
      type: date
check_bundles:
  - name: page_views
    defaults:
      table: page_views   # in the secret's DATABASE; another database's as database.table, e.g. sales.orders
    checks:
      - check_type: NullRatioCheck
        check_column: user_id
        upper_threshold: 0.01
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

Pass the password as a variable, so it isn't stored in the configuration; koality masks variable values in its
messages:

```bash
koality validate --config_path checks.yaml --connect -dsv CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD"
koality run --config_path checks.yaml -dsv CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD"
```

Each ClickHouse database is a schema of the attached catalog, so a table is named `table` in the secret's `DATABASE`
or `database.table` in another one. See the extension's documentation for its other options and settings.

## Results

With `result_table` (or `keys_table`) set, koality creates the table in ClickHouse if it doesn't exist yet and appends
a row per check. The extension creates it with the `MergeTree` engine (its `ch_default_table_engine` setting, e.g.
`SET ch_default_table_engine = 'ReplicatedMergeTree(...)'` in `database_setup` on a cluster) and `Nullable` columns:
`DATE` a `Date32`, `VALUE` and the thresholds `Float64` (an open threshold is stored as `-inf` or `inf`), and
`INSERT_TIMESTAMP` a `DateTime64(6, 'UTC')`, which DuckDB reads back as a `TIMESTAMP WITH TIME ZONE`. To create the
tables yourself, e.g. with another engine or ordering key, create them with these columns before the first run. The
user needs `SELECT` on the checked tables and, for results, `SELECT` and `INSERT` on the result table (and
`CREATE TABLE` on its database, to create it on the first run); adaptive thresholds read their history from it.

## What ClickHouse runs and how values arrive

Koality reads each table once per run, with one query for all checks on it (or a query per part of the fetch
where checks of other days read other columns, see `koality explain`); the extension
pushes its filters and the columns it needs down to ClickHouse, so only the rows they select leave the server. It
doesn't push down aggregates: also with `aggregate_at_source`, DuckDB computes them over the rows the extension
reads, so their values are DuckDB's. To see the statements sent to ClickHouse, add
`SET ch_debug_show_queries = true;` to `database_setup`. ClickHouse compares text byte by byte, as DuckDB does.

- **NULLs:** only a `Nullable(...)` column holds NULL. A column that isn't stores its type's default instead (an
  empty string, 0, `1970-01-01`) where a NULL was inserted, so a `NullRatioCheck` on it is always 0: check for the
  default instead, e.g. with a `ConditionCheck` of `{column:name} = ''`.
- **Times:** a `DateTime` or `DateTime64` is an instant and arrives as a `TIMESTAMP WITH TIME ZONE`, whatever its
  column's or the server's time zone; a date filter on it selects the instants of the UTC day, as koality's dates are
  (the extension doesn't push the cast to a date down, so it's DuckDB's). A `TIMESTAMP` without a time zone written
  through the extension is taken as the DuckDB session's local time, UTC in koality's own connection.
- **Other types:** a `FixedString(n)` arrives padded with `\0` bytes to its length, so filter and compare it with the
  padding (as in ClickHouse itself); `LowCardinality(String)` arrives as text, `Decimal` as `DECIMAL`, and a `Float64`
  keeps its NaN and infinity.
- **Expressions on the extension's rows:** DuckDB evaluates some expressions wrongly on the rows the extension
  returns: in `SELECT x IS NULL FROM ch.events.page_views`, a NULL gives `false`, and an aggregate over `x IN (...)`
  crashes the connection ([reported](https://github.com/altertable-ai/duckdb-clickhouse/issues/7)). Koality's values aren't affected: it computes its checks on the rows it staged in DuckDB
  first, also without a `database_accessor` (where a `CustomSqlCheck`'s `columns` then count), and with
  `aggregate_at_source` only what is right on the extension's rows. A check column that is an expression with e.g.
  `IS NULL`, or a `ReconciliationCheck` side's aggregate (`right_accessor`) with an `IS NULL`, an `IN` or an uncommon
  function, is computed on the side's fetched rows, the columns the aggregate references. A DuckDB view of yours that
  has such an expression over a ClickHouse table returns the wrong values itself: compute it in ClickHouse, e.g. with
  `clickhouse_query('ch', 'SELECT ...')`
  ([#580](https://github.com/ottogroup/koality/issues/580)).
