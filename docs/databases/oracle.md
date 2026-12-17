# Oracle

Koality checks tables in Oracle through a community extension that attaches the database as a DuckDB catalog. There
are two, and CI runs every check type with both against Oracle Free 26ai (the contract suite against emulated
services), including writing results and failing keys:

- [`oracle_scanner`](https://duckdb.org/community_extensions/extensions/oracle_scanner) speaks Oracle's network
  protocol itself, so it needs no Oracle client, and it can create the `result_table`. Use this one unless something
  speaks against it.
- [`oracle`](https://duckdb.org/community_extensions/extensions/oracle) loads Oracle Instant Client (19c, 21c or 23ai),
  which you install, when it connects.

Other versions of Oracle and Autonomous Database aren't tested.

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
  SET oracle_unconstrained_number = 'double';  -- a plain NUMBER as a number, not text (see "Numbers" below)
  ATTACH 'shop_db' AS shop (TYPE oracle_scanner);  -- the secret's name
database_accessor: shop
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

Oracle upper-cases unquoted names (`ORDERS`, `ORDER_DATE`); the configuration may write them in any case.

## Values

Koality computes its checks in DuckDB over the rows it reads. The extensions send Oracle a filter, and with
`aggregate_at_source` an aggregate, only where Oracle's answer is DuckDB's, and leave the others to DuckDB. CI checks
that for the differences below, also in sessions whose `NLS_COMP` is `LINGUISTIC` and `NLS_SORT` is `BINARY_CI`, where
Oracle compares `'ok'` and `'OK'` as equal. A date filter's day reaches Oracle as a range, also on a `DATE` with a time
of day. `koality explain --connect` shows the filters sent.

- **Empty strings are NULL** in Oracle, so a `NullRatioCheck` counts them, and `filters` with `value: ""` select
  nothing (with `operator: "!="`, every value).
- **CHAR(n)** is padded with blanks to its length, and DuckDB compares the blanks: filter `'ok   '`, not `'ok'`, in a
  `CHAR(5)`, also in a `value_set` or a regular expression.
- **Numbers:** `oracle_scanner` reads a `NUMBER` declared without a precision as text by default, so a `SumCheck` or
  `AverageCheck` on it is an `ERROR`, as is a `MaxCheck` or `MinCheck`, which names the column's type and the `cast`
  ([#837](https://github.com/ottogroup/koality/issues/837)). Set `oracle_unconstrained_number` to `'double'`, as above
  (digits beyond about 15 are lost, e.g. of long keys), or to a type like `'decimal(38, 10)'`; or leave it and give the
  check a `cast`, e.g. `cast: {amount: "DECIMAL(38, 10)"}`.
  `oracle_scanner` also reads a `FLOAT` column as text, whatever that setting: give its checks a `cast`, e.g.
  `cast: {amount: DOUBLE}`. The `oracle` extension reads both as a `DOUBLE` (its `oracle_number_as` setting for the
  `NUMBER`). A `NUMBER(p, s)`, `BINARY_FLOAT` or `BINARY_DOUBLE` is a number in both.
- **Times:** a `DATE` is a `TIMESTAMP` in DuckDB. `oracle_scanner` reads a `TIMESTAMP WITH TIME ZONE` as text with
  its offset and `WITH LOCAL TIME ZONE` as a `TIMESTAMP WITH TIME ZONE`; `oracle` reads both as a `TIMESTAMP` in UTC.
- **BOOLEAN** (23ai and later): `oracle` can't read a table with such a column at all; `oracle_scanner` can.

## Results

With `result_table` (or `keys_table`) set, `oracle_scanner` creates the table on the first run, in the user's schema or
the one it's named with, and koality appends a row per check. Both tables are written in one transaction. The columns
are a `DATE`, `VARCHAR2(4000 BYTE)`, `BINARY_DOUBLE` and `TIMESTAMP(6)`, with the names quoted as koality writes them
(`"DATE"`, `"TABLE"`; a table `dqm_results` is in lower case, so query it as `"dqm_results"`). An open threshold
(`lower_threshold` or `upper_threshold` not set) is stored as `NULL`, as is a NaN value. A text longer than 4000 bytes
fails the write: a `keys_table`'s `KEYS`, a `schema_table`'s (the columns and types of a wide table) or the identifier
of a filter with a long list. Create such a table yourself, with a `CLOB` for that column. Oracle stores an empty
identifier as `NULL`, so adaptive thresholds and alerts with `changes` don't find its earlier results. The user needs
`SELECT` on the checked tables and, for results, `CREATE TABLE` and a quota on its tablespace.

The `oracle` extension can't create tables. Create them before the first run, e.g.

```sql
CREATE TABLE "dqm_results" (
    "DATE" DATE, "METRIC_NAME" VARCHAR2(4000), "TABLE" VARCHAR2(4000), "IDENTIFIER" VARCHAR2(4000),
    "COLUMN" VARCHAR2(4000), "VALUE" BINARY_DOUBLE, "LOWER_THRESHOLD" BINARY_DOUBLE, "UPPER_THRESHOLD" BINARY_DOUBLE,
    "RESULT" VARCHAR2(4000), "INSERT_TIMESTAMP" TIMESTAMP(6)
);
```

(`IDENTIFIER` is named as in the results, see `identifier_format`), or write results to another database, e.g. a DuckDB file
attached in `database_setup` as `results_db` (`result_table: results_db.main.dqm_results`).

`koality init --tables` lists a user's own tables under the schema `main` with `oracle_scanner`, and twice with
`oracle`, under `main` and the user's name: select one, e.g. `--tables "main.*"`.
