# MySQL and MariaDB

Koality checks tables in MySQL and MariaDB through DuckDB's core
[`mysql` extension](https://duckdb.org/docs/stable/core_extensions/mysql), which attaches a database as a DuckDB
catalog. It reads them as koality's default backend does, and CI runs every check type against MySQL 8.4 and MariaDB
11.4 (the contract suite against emulated services), including writing results to them.

## Configuration

```yaml
name: orders-dqm
extensions:
  - mysql                 # installed and loaded before database_setup (`koality setup` installs it ahead of a run)
database_setup: |
  CREATE SECRET shop_db (
      TYPE mysql,
      HOST 'db.example.com',
      PORT 3306,
      DATABASE 'shop',
      USER 'koality',
      PASSWORD '${MYSQL_PASSWORD}'
  );
  ATTACH '' AS shop (TYPE mysql, SECRET shop_db);
database_accessor: shop   # the name the database is attached as
defaults:
  result_table: dqm_results
  filters:
    partition_date:
      column: order_date
      value: yesterday
      type: date
check_bundles:
  - name: orders
    defaults:
      table: orders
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
koality run --config_path checks.yaml -dsv MYSQL_PASSWORD="$MYSQL_PASSWORD"
```

Instead of a secret, `ATTACH` also takes a connection string
(`ATTACH 'host=db.example.com database=shop user=koality' AS shop (TYPE mysql)`); the extension reads the
`MYSQL_PWD` environment variable for the password.

## Results

With `result_table` set, koality creates the table in the database if it doesn't exist yet and appends a row per
check. MySQL's `DOUBLE` has no infinity or NaN, so an open threshold (`lower_threshold` or `upper_threshold` not set)
is stored as `NULL`, as is a NaN value (which adaptive thresholds then leave out of the history); a missing-data row's
thresholds are `NULL` too. The user needs `SELECT` on the checked tables and, for results, `SELECT` and `INSERT` on
the result table (and `CREATE` on its database, to create the table on the first run). To check without writing,
leave `result_table` out and attach the database read-only: `ATTACH '' AS shop (TYPE mysql, SECRET shop_db, READ_ONLY)`.

## What MySQL runs

Koality reads each table once per run, with one query for all checks on it (see `koality explain`); the extension
pushes its filters down to MySQL, so only the rows they select leave the database. To see the statements sent to
MySQL, add `SET mysql_debug_show_queries = true;` to `database_setup`.
