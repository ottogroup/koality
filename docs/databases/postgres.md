# PostgreSQL

Koality checks tables in PostgreSQL through DuckDB's core
[`postgres` extension](https://duckdb.org/docs/stable/core_extensions/postgres), which attaches a Postgres database
as a DuckDB catalog. It uses koality's default backend, and CI runs every check type against Postgres 17 (the
contract suite against emulated services), including writing results to it.

## Configuration

```yaml
name: orders-dqm
extensions:
  - postgres              # installed and loaded before database_setup (`koality setup` installs it ahead of a run)
database_setup: |
  CREATE SECRET shop_db (
      TYPE postgres,
      HOST 'db.example.com',
      PORT 5432,
      DATABASE 'shop',
      USER 'koality',
      PASSWORD '${PG_PASSWORD}'
  );
  ATTACH '' AS shop (TYPE postgres, SECRET shop_db);
database_accessor: shop   # the name the database is attached as
defaults:
  result_table: dqm.results
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: sales.orders # schema.table; a table in the `public` schema can be named without it
    checks:
      - check_type: NullRatioCheck
        check_column: amount
        upper_threshold: 0.01
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

Pass the password as a variable, so it isn't stored in the configuration; koality masks variable values in its
messages:

```bash
koality validate --config_path checks.yaml --connect -dsv PG_PASSWORD="$PG_PASSWORD"
koality run --config_path checks.yaml -dsv PG_PASSWORD="$PG_PASSWORD"
```

Instead of a secret, `ATTACH` also takes a connection string
(`ATTACH 'host=db.example.com dbname=shop user=koality' AS shop (TYPE postgres)`), and the extension reads the
usual `PGHOST`, `PGPASSWORD`, … environment variables, as `libpq` does.

## Results

With `result_table` set, koality creates the table if it doesn't exist yet (on the first run) and appends a row per
check. The table name is relative to `database_accessor`, as the checks' tables are; its schema (`dqm` above) must
exist. The columns get Postgres types:

| Column | Type |
|---|---|
| `DATE` | `date` |
| `METRIC_NAME`, `TABLE`, the identifier column, `COLUMN`, `RESULT` | `character varying` |
| `VALUE`, `LOWER_THRESHOLD`, `UPPER_THRESHOLD` | `double precision` (an unset threshold is `-Infinity` or `Infinity`) |
| `INSERT_TIMESTAMP` | `timestamp without time zone` (UTC) |

The column names are upper case, so quote them in Postgres (`SELECT "VALUE" FROM dqm.results`).

The user needs `SELECT` on the checked tables and, for results, `INSERT` on the result table and `USAGE` on its
schema; `CREATE` on the schema only to create the table, e.g. on the first run. So an admin can create the table (a run
as the admin does) and grant the koality user only `INSERT` on it. With `adaptive_thresholds`, the user also reads the
table (`SELECT`). To check without writing, leave `result_table` out and attach the database read-only:
`ATTACH '' AS shop (TYPE postgres, SECRET shop_db, READ_ONLY)`.

## What Postgres runs

Koality reads each table once per run, with one query for all checks on it (or a query per part of the fetch
where checks of other days read other columns, see `koality explain`), and DuckDB
pushes that query's columns and filters down to Postgres: only the columns the checks use, and only the rows their
filters select, leave the database. For the configuration above, run on 2024-01-06 (so `yesterday` is 2024-01-05),
Postgres reads the rows with a statement like this (its exact form depends on the DuckDB version and the column types):

```sql
COPY (SELECT "order_date", "amount" FROM "sales"."orders" WHERE "order_date" = '2024-01-05') TO STDOUT (FORMAT "binary");
```

This is DuckDB's default (`pg_enable_filter_pushdown`; DuckDB 2.0 also pushes whole queries into Postgres where it
can, `pg_enable_remote_pushdown`). To see the statements sent to Postgres, add `SET pg_debug_show_queries = true;`
to `database_setup`. Other settings of the extension, e.g. its connection pool, can be set there too.

A filter with negative infinity (e.g. `x > -inf`, to leave out non-finite values) isn't sent to Postgres: the extension
sends it as `'inf'`. DuckDB applies it to the fetched rows, and a check with it isn't computed at the source with
`aggregate_at_source` ([#704](https://github.com/ottogroup/koality/issues/704),
[duckdb-postgres#687](https://github.com/duckdb/duckdb-postgres/issues/687), fixed upstream by
[duckdb-postgres#692](https://github.com/duckdb/duckdb-postgres/pull/692)). So is a text value with a backslash, which
the extension doesn't escape, and which Postgres reads as an escape with `standard_conforming_strings` off
([#716](https://github.com/ottogroup/koality/issues/716)); a filter on a `real` column, which the extension compares in
double precision, where the stored `0.1` isn't `0.1` ([#702](https://github.com/ottogroup/koality/issues/702),
[duckdb-postgres#688](https://github.com/duckdb/duckdb-postgres/issues/688), fixed upstream by
[duckdb-postgres#693](https://github.com/duckdb/duckdb-postgres/pull/693)); and one on an ENUM column, whose `=`, `!=`
or one-value `IN` the extension can't push down ([#705](https://github.com/ottogroup/koality/issues/705),
[duckdb-postgres#628](https://github.com/duckdb/duckdb-postgres/issues/628)); and one on a `numeric` without precision
(or of more than 38 digits), which the extension reads as `DOUBLE` and Postgres compares as the exact number, where
`= 1.123456789012345678`, sent rounded to a double, selects no row
([#920](https://github.com/ottogroup/koality/issues/920)). For that, koality reads the column types
of each table with a filter other than a date filter once per run: DuckDB's (a `SELECT * ... LIMIT 0`) and Postgres's
own (a query of `pg_attribute` through `postgres_query`, see below); if DuckDB's can't be read, every filter on the
table is applied in DuckDB only, and if Postgres's can't, every text filter. These rules also hold without a
`database_accessor` (a table qualified with its catalog, whose rows a check with such a filter then reads staged without
it) and for a DuckDB view over a Postgres table, whose text filters are then all applied in DuckDB only, as its columns'
Postgres types aren't looked up ([#713](https://github.com/ottogroup/koality/issues/713)).

Without a `database_accessor`, a check's query that DuckDB pushes to Postgres as a whole is computed by Postgres's
rules: a sum or average of `double precision` values beyond its range is an error there (`value out of range:
overflow`), where DuckDB's is infinite, and so is one of an `oid` column (`function sum(oid) does not exist`); the
check's result is an ERROR. With a `database_accessor`, or with `SET pg_enable_remote_pushdown = false;` before the
`ATTACH` in `database_setup`, DuckDB computes them ([#905](https://github.com/ottogroup/koality/issues/905)).

A column with a nondeterministic collation (e.g. a case-insensitive ICU one, `deterministic = false`) compares and
counts text by it in Postgres, e.g. `'ok'` and `'OK'` as one value, also in a query the extension pushes to
Postgres as a whole. Koality's values are DuckDB's, also with `aggregate_at_source`: with DuckDB 2.0's `postgres`
extension, its queries, which it stages into its own catalog, aren't pushed as a whole, and DuckDB filters and counts
such a column ([#508](https://github.com/ottogroup/koality/issues/508)), also with a `!=`, `NOT IN`, `NOT LIKE` or
range filter, which there would drop e.g. `'OK'` for `!= 'ok'`
([#529](https://github.com/ottogroup/koality/issues/529)). A query of your own sent to Postgres, e.g. with
`postgres_query` in a `CustomSqlCheck`, follows the collation.

Two text types compare in Postgres otherwise than DuckDB, which reads them as `VARCHAR`: `citext` case-insensitively,
and `character(n)` without trailing blanks (DuckDB reads `'ok   '` as `'ok'`). A text filter on such a column, also of
a domain over one, is handled as on SQL Server: an `=`, `IN` or (on `citext`) `LIKE` is sent and DuckDB filters the
fetched rows again, the others are applied in DuckDB only, and a check with it isn't computed at the source; koality
looks these columns up in `pg_attribute` with `postgres_query`
([#706](https://github.com/ottogroup/koality/issues/706),
[duckdb-postgres#689](https://github.com/duckdb/duckdb-postgres/issues/689), fixed upstream by
[duckdb-postgres#694](https://github.com/duckdb/duckdb-postgres/pull/694)). The three fixes upstream aren't in the
`core` build for DuckDB 2.0.1 yet; they were merged into the extension's `main` on 2026-12-18, so a
[nightly build](../configuration.md#nightly-extension-builds) (`core_nightly`) made after that has them. Koality's
workarounds are right with either build.

The extension reads more of Postgres's types as `VARCHAR`, e.g. `json`, `jsonb`, `xml`, `inet`, `cidr`, `macaddr`,
`money`, `tsvector`, range types and `pg_lsn`, which Postgres compares as their type, or can't compare with text at all
(`operator does not exist: json = unknown`). A filter on such a column, found in the same lookup (any type but `text`,
`varchar`, `name` and `char`), is applied in DuckDB only, to the text DuckDB reads (e.g. `'$2.00'`, `'10.0.0.1/32'`),
and a check with it isn't computed at the source. Without a `database_accessor`, a `MatchRateCheck` or `RowDiffCheck`
reading such a column reads its rows staged in DuckDB, which joins them as text
([#885](https://github.com/ottogroup/koality/issues/885)).
