# Results

A run gives each check a result: its value, its thresholds and whether it passed. The results set `koality run`'s
exit code, can be appended to a table, and the failures can be written to a log file.

## Result fields

Each check returns a result dictionary with the following fields:

| Field             | Description                                                      |
|-------------------|------------------------------------------------------------------|
| `DATE`            | The date the check was run for                                   |
| `METRIC_NAME`     | Name of the metric/check                                         |
| `IDENTIFIER`      | Identifier value (format depends on `identifier_format` setting and the filter's [operator](identifier_filters.md#identifiers-of-other-operators)) |
| `TABLE`           | Table being checked                                              |
| `COLUMN`          | Column being checked                                             |
| `VALUE`           | Actual value measured                                            |
| `LOWER_THRESHOLD` | Lower threshold for passing                                      |
| `UPPER_THRESHOLD` | Upper threshold for passing                                      |
| `RESULT`          | `SUCCESS`, `FAIL`, `WARN`, `MONITOR_ONLY`, or `ERROR`            |

A check whose filters select no rows ([missing data](checks/index.md#missing-data)) returns four of them instead:
`DATE`, `METRIC_NAME` (`data_exists`), the identifier and `TABLE`, and `RESULT` only as `WARN` with
`missing_data: warn` (a failure has none). A check whose query finds its table missing (e.g. a `SchemaCheck`'s)
returns all of them, with `METRIC_NAME` `table_exists`, `COLUMN`, `VALUE` and both thresholds `None`, and `RESULT`
`FAIL`. `executor.run()` returns them so; the [report](#reports) has a record per check for them too, with the
check's column, thresholds and `result` ([#743](https://github.com/ottogroup/koality/issues/743)).

## The result table

Set `defaults.result_table` to append each run's results, plus an `INSERT_TIMESTAMP`, to a table. The table is
created if it does not exist and is resolved like a check's `table`: inside the `database_accessor` database, or the
session's current database if there is no accessor.

```yaml
database_setup: |
  ATTACH 'warehouse.duckdb' AS warehouse;
database_accessor: warehouse
defaults:
  result_table: dqm_results    # -> warehouse.main.dqm_results
```

Outside BigQuery, `VALUE`, `LOWER_THRESHOLD` and `UPPER_THRESHOLD` are `DOUBLE` (open thresholds are `±inf`, as
DuckDB and PostgreSQL store them; MySQL, MariaDB and SQL Server, which have no infinity, and Oracle, whose extensions don't write it to
every column, store them and a NaN value as `NULL`), `DATE` is a `DATE`, `INSERT_TIMESTAMP` is a
UTC `TIMESTAMP` (SQLite, which has neither type, stores both as text; an existing table's `TIMESTAMP WITH TIME ZONE`
gets the run's instant, also with `SET TimeZone`), and the other fields are `VARCHAR`. An `INSERT_TIMESTAMP` is in whole
milliseconds; koality 1.x wrote microseconds, by which
[adaptive thresholds](checks/index.md#adaptive-thresholds) recognize the values it rounded. So it doesn't identify a
run: runs that start in the same millisecond write the same one, and their checks' latest results (for adaptive
thresholds and alerts with `changes`) and keys can't be told apart
([#905](https://github.com/ottogroup/koality/issues/905)). The
identifier column is named as in the result dictionary (`IDENTIFIER`, or per `identifier_format`).

For BigQuery, `result_table` (`dataset.table` or `project.dataset.table`) is put in backticks as a check's `table` is,
so a dash or a quoted part works there too, and the
attached database must not be `READ_ONLY`. The table uses the corresponding BigQuery types (`FLOAT64`, `DATE`,
`TIMESTAMP`, `STRING`). koality inserts into it and creates it only if BigQuery doesn't find it (e.g. on the first run),
so an account that may insert into an existing table needn't be allowed to create tables. A run's results are one
INSERT, so all or none are written, unless it's longer than the 1 MB BigQuery takes (from about 4,500 results): then
they're written in as few INSERTs as fit, and if one fails, the error says how many rows the ones before wrote, with
their `INSERT_TIMESTAMP` ([#755](https://github.com/ottogroup/koality/issues/755)).

Missing data is written apart from the checks' rows: the checks of a table and date without data share one row per
`METRIC_NAME` (`data_exists` or `table_exists`) and `RESULT` (`FAIL`, or `WARN` with `missing_data: warn`), whose
identifier column joins their identifiers with `, ` (e.g. `shop=S2, shop=S4`, also of an identifier filter's values
with [`each`](identifier_filters.md#a-result-per-value-each)), and whose `COLUMN`, `VALUE` and both thresholds are
`NULL`. So a dashboard looking for one identifier's missing data finds it in that list, not by
`IDENTIFIER = 'shop=S2'`.

`koality run` uses an in-memory DuckDB session. If `result_table` resolves to an in-memory database (e.g. no
`database_accessor` and no attached file), the results are lost when koality exits, and koality logs a warning.

A `result_table` or `keys_table` that can't be written stops the run before its checks query the source (exit code
`2`), and `koality validate --connect` reports it: an existing table without a column the run writes, e.g. the
identifier column after `identifier_format` changed, and in a database DuckDB attaches as a catalog (not BigQuery's or
Snowflake's), one in a database attached `READ_ONLY` (keep it in another attached database instead, see
[Results in another database](#results-in-another-database)) or in a schema that doesn't exist. Its columns are looked up for it (for BigQuery and
Snowflake, a query of the dataset's or database's `INFORMATION_SCHEMA`)
([#552](https://github.com/ottogroup/koality/issues/552), [#557](https://github.com/ottogroup/koality/issues/557)).

### Results in another database

Set `defaults.result_accessor` to the name of another database attached in `database_setup` to keep `result_table`
and `keys_table` there: that database's backend creates and writes them, and reads `result_table` for
[adaptive thresholds](checks/index.md#adaptive-thresholds), resolving them as it resolves a check's `table`. So the
source can stay read-only, e.g. a BigQuery project read by an account with `roles/bigquery.dataViewer` and
`roles/bigquery.jobUser` only, or Snowflake read by a role without `INSERT`
([#561](https://github.com/ottogroup/koality/issues/561)):

```yaml
database_setup: |
  ATTACH 'project=my-gcp-project' AS bq (TYPE bigquery, READ_ONLY);
  ATTACH 'dq_results.duckdb' AS results;
database_accessor: bq
defaults:
  result_accessor: results
  result_table: dqm_results    # -> results.main.dqm_results
  keys_table: dqm_failing_keys
```

Without `result_accessor`, the tables are in `database_accessor`'s database. Through DuckDB's catalogs (e.g.
Postgres, DuckDB files, Athena), a name with another attached database's name as its first part
(`results.main.dqm_results`) works too, but BigQuery and Snowflake take every name as one of theirs, so they need
`result_accessor`. A `result_accessor` that isn't attached stops the run before the checks query the source, and
`koality validate --connect` reports it.

### The keys table

Set `defaults.keys_table` to also append the keys of failed checks' failing rows to a table, a row each: those of the
checks with [`diagnostics.key_columns`](#the-failing-rows-keys), and a [`RowDiffCheck`](checks/row_diff.md)'s
differing keys (its join columns), whose value crossed its thresholds (`FAIL` or `WARN`),
at most `defaults.keys_limit` (10,000 by default) per check, the first by key. The diagnostics still list only
`sample_size` of them.

```yaml
defaults:
  result_table: dqm_results
  keys_table: dqm_failing_keys
  keys_limit: 10000            # per check
  diagnostics:
    key_columns: [order_id]
```

Its columns are `DATE`, `METRIC_NAME`, `TABLE`, the identifier column and `COLUMN`, as in the check's result, `KEYS`,
the row's key columns as a JSON object (e.g. `{"order_id": 17}`, as checks may have other key columns), and
`INSERT_TIMESTAMP`, the same as the run's results', so the keys can be joined to them. It's resolved, created and written like `result_table` (it can't be the same table), also through
BigQuery (in INSERTs of at most 1,000 rows and 1 MB); a run without failing keys writes nothing, and koality warns if no
check has `key_columns`. Writing it fails the run as writing `result_table` does: the log file is written, then the
checks' alert and the error's go out. koality only appends to it, also keys that are personal data (e.g. customer
ids): delete old rows as your retention rules say ([Personal data](#personal-data)).

### The schema table

`defaults.schema_table` keeps the columns of the tables of [`SchemaCheck`s with
`expected: previous`](checks/schema.md#changes-since-the-last-run), which the next run compares with: a row per
check and run, with `keys_table`'s columns (`DATE`, `METRIC_NAME`, `TABLE`, the identifier column, `COLUMN`, `KEYS`
and `INSERT_TIMESTAMP`), `KEYS` the table's columns and their types as a JSON object. It's created and written like
`result_table`, after it ([#631](https://github.com/ottogroup/koality/issues/631)).

### Writing the results and keys together

A run's results and keys are written in one transaction where `result_table` and `keys_table` are in the same
database that DuckDB attaches as a catalog and that takes part in DuckDB's transactions: a DuckDB file, DuckLake,
PostgreSQL, MySQL or MariaDB (tables of a transactional engine, e.g. InnoDB, their default) or SQLite. Either both are
written or neither, so a run that failed writing them can be run again without its results appended twice. Elsewhere
(BigQuery, Snowflake, Redshift, SQL Server, or the two tables in different databases), the keys are written first,
then the results: if the results can't be written, the keys are left behind, which no result's `INSERT_TIMESTAMP`
joins, and the error says that they were written
([#679](https://github.com/ottogroup/koality/issues/679)).

### Runs that overlap

Runs that overlap (two schedules, parallel tasks of a DAG, a CI matrix) can share `result_table` and `keys_table` in a
database server (PostgreSQL, MySQL, BigQuery, ...): when the first runs create them at the same time, a run whose
`CREATE TABLE` loses the race uses the table the other run created
([#678](https://github.com/ottogroup/koality/issues/678)), and one that MySQL or MariaDB rolls back for a deadlock
(`Deadlock found when trying to get lock`) writes its results and keys again, for about half a minute at most
([#823](https://github.com/ottogroup/koality/issues/823)). In files:

- **SQLite** takes one writer at a time: a run whose write finds the database locked (`database is locked`) waits and
  tries again, for about half a minute in all, before it fails.
- **A DuckDB file** takes one process at a time, readers too: a second run fails at its `ATTACH` in `database_setup`
  (`Could not set lock on file`, exit code `2`) as long as the first one runs. Give each run that may overlap a file of
  its own, or keep the results in a database server or in SQLite
  ([#680](https://github.com/ottogroup/koality/issues/680)).

## Reports

`koality run --format` writes a report of the run, to standard output or, with `--output`, to a file (replacing it):

```bash
koality run --config_path checks.yaml --format json --output koality.json      # for tools
koality run --config_path checks.yaml --format junit --output koality.xml      # for CI systems
koality run --config_path checks.yaml --format markdown >> "$GITHUB_STEP_SUMMARY"  # for people
```

| Format | What it is |
|---|---|
| `json` | `{"name", "started_at", "duration_seconds", "koality_version", "insert_timestamp", "error", "stopped_on", "summary": {"checks", "passed", "failed", "errored", "warned", "monitor_only"}, "checks": [...]}`, a record per check with its `bundle`, `index`, `check_type`, `metric`, `table`, `column`, `identifier`, `date`, `result`, `value`, `lower_threshold`, `upper_threshold`, `duration_seconds`, `insert_timestamp`, `message` and `diagnostics`; open thresholds are `null` |
| `junit` | JUnit XML: a test suite per bundle and a test case per check, a failed check as a `<failure>` and an errored one as an `<error>`, with its message (and the failed query), a warning as a passed test case with its message in `<system-out>`, each with its `time` (a suite's also its `timestamp`, in UTC); a run that stopped after its checks had results adds a suite `koality run` with an `<error>` that says so; CI systems such as GitLab, Jenkins or Azure DevOps show them as tests |
| `markdown` | the counts and the run's duration, a table with a row per check, and the failures and warnings with their messages, e.g. for a GitHub Actions job summary or a pull request comment; a run that stopped after its checks had results has a 💥 headline and a line that says so |

The run's `started_at` is in UTC; its `duration_seconds` is the time loading the data and running the checks took
(not writing the results). A check's is that of its own query (and of the query whether its data exists, for the
first check of that data), so the slow checks stand out; it leaves out what's staged for it before the checks run: the
fetch of its table's rows, its aggregate computed at the source (`aggregate_at_source`), a two-table check's side in
another database and a source query (e.g. a `FreshnessCheck`'s), and the fetch of its rows for diagnostics with
`aggregate_at_source`. `insert_timestamp` is the `INSERT_TIMESTAMP` the run wrote its rows into `result_table` and
`keys_table` with (`null` if none), to join the report to them; a table that stores timestamps less precisely (e.g.
MySQL's `DATETIME`, whole seconds) has it rounded. A run of several days (`--from/--to`) writes each day's rows with
an `INSERT_TIMESTAMP` of its own: the run's `insert_timestamp` is the latest day's, and each check's
`insert_timestamp` that of its own rows, which joins every check to them
([#649](https://github.com/ottogroup/koality/issues/649)); a check without data to its table's shared `data_exists`
row (see [The result table](#the-result-table)), whose identifier lists the check's with the others'. A webhook alert's JSON report has these fields too, apart
from `stopped_on`, and `error` only in the alert about an error (which says the day in its `text`); the checks' alert
goes out after the results are written, so that an alert cut short (e.g. by a SIGTERM while a webhook answers slowly)
doesn't lose them ([#647](https://github.com/ottogroup/koality/issues/647)).

The report is written after the checks ran, whether they passed or not, and the exit code stays the same, unless the
report can't be written (exit code 2, e.g. a missing directory of `--output`). Also a run that stops after its checks
(or some days') had results writes it, and says so ([#648](https://github.com/ottogroup/koality/issues/648)): its
`error` is the error's type (as in the alerts, e.g. `DatabaseError (see the run's log)`), or `interrupted`, and
`stopped_on` the day a run of several days stopped on (both `null` for a run that went through); e.g. writing the
results (or `log_path`) failed (exit code 2), a day of a range stopped with an error (2), or the run was interrupted
before its results were written (130, or 143 by SIGTERM; an interrupted run sends no alert). A run interrupted while
its alerts are sent, after it wrote its results and `log_path`, writes its report as that of a run that went through,
as its `log_path` block says. A run that stops before (exit code 2, e.g. an invalid configuration or a database that can't be attached)
writes none, and removes an existing `--output` file, so that an earlier run's report doesn't pass for its own. In
Python, `koality.report.render(executor, "json")` returns the report of an executor that has run.

A report has the failed checks' messages and diagnostics, which may list values of the data
([Personal data](#personal-data)): mind where it's posted, e.g. a pull request comment in a public repository.

## Alerts

`defaults.alerts` sends a message to a Slack or Microsoft Teams channel, or to any webhook, when checks fail or
error:

```yaml
name: orders-checks
database_setup: CREATE TABLE orders AS SELECT 1 AS id
database_accessor: ""
defaults:
  alerts:
    - type: slack                 # slack | teams | webhook
      url: ${SLACK_WEBHOOK_URL}   # the environment variable's value, when the alert is sent
      on: [fail, error, warn]     # the default; [error]: only for errored checks
check_bundles:
  - name: orders
    defaults:
      table: orders
    checks:
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1
```

After the checks ran, each alert sends one message if a check has a result in its `on` (`fail`, which includes
missing data, also of monitor-only checks, which otherwise don't fail, `error`, and `warn`, a check with
`severity: warning` that crossed its thresholds, or missing data with `missing_data: warn`): the counts and a line per
such check with its message, missing data first, a line per table and date for all its checks (as in the log), e.g.

```text
❌ koality: orders-checks
9 checks: 1 passed, 7 failed, 1 errored.
• No data in returns on 2024-01-10 for: shop=S2, shop=S4 (6 checks)
• orders, check 1 (ValueSetCheck): ALL: Metric status_values_in_set_ratio failed on 2024-01-10 for orders. …
• orders, check 2 (AverageCheck): ALL: Metric amount_avg query errored with Binder Error: …
```

A message lists 20 lines, then how many more checks there are. One that lists only warnings is titled `⚠️` instead
of `❌`.

| Type | `url` | Sends |
|---|---|---|
| `slack` | a Slack [incoming webhook](https://api.slack.com/messaging/webhooks) | `{"text": ...}` |
| `teams` | a Teams channel's Workflows webhook ("Post to a channel when a webhook request is received") | an Adaptive Card |
| `webhook` | any http(s) URL (`user:password@` in it: basic authentication; percent-encode a `?`, `#`, `/` or `@` in the user or password as `%3F`, `%23`, `%2F` and `%40`; an `@` after a host without a dot, other than `localhost` or an IP, is taken for such a user: that alert isn't sent, which `koality validate` warns about, also for a `${VAR}` URL whose variable is set; percent-encode such an `@` after the host as `%40`) | the [JSON report](#reports) of the alert's checks, its `text`, and `error` for a run error (with the checks' records if they ran, else none) |

- **The URL is a secret:** write `${VAR}`, which koality replaces with the environment variable `VAR` when it sends
  the alert, e.g. from a CI secret, and keep the URL out of the configuration. koality never logs it.
- **Per bundle:** a bundle's `defaults.alerts` replaces `defaults.alerts` for its checks, e.g. to alert the team
  that owns its table; `alerts: []` sends none. Bundles with the same alert (type, URL, `on`, `changes` and
  `include_values`) share its message, `required` if one of them is.
- **Run errors:** a run that fails before its checks have results, e.g. because `database_setup` fails or their data
  can't be loaded, sends the error's type to the alerts with `error` in their `on`; its message, which may repeat
  secrets of `database_setup`, is only in the run's log. So does a run whose checks ran but whose `result_table` or
  `log_path` can't be written, after the checks' alert. A configuration that can't be loaded has no alerts to send.
  `koality validate --connect` and `explain --connect` send none.
- **Changes and recoveries:** with `changes: true`, an alert lists only the checks whose result isn't their last one
  in [`result_table`](#the-result-table) (new failures, not known ones), then how many others have the same result as
  in their last run; a run without such a check sends nothing. `recovered` in `on` lists the checks that pass after a
  last result the alert is on (`fail`, `error`, `warn`; with `recovered` alone, a failure or error), titled `✅` if no
  check fails (or warns, with `warn` in `on`). A check's last result is its latest row there before the run (by
  `INSERT_TIMESTAMP`, of any date, so a rerun of a day counts too), or its table's missing data with its identifier,
  if that's later; in a run of several days (`--from`/`--to`), the day before's. So after a backfill of earlier days,
  the next run compares with the backfill's last day. Two checks of the same metric, table, column and identifier
  (e.g. a failing and a warning threshold on `row_count`) can't be told apart there, so they're listed every run (the
  log warns about it): give one a `metric_name`. Missing data is one row per table and date for all the table's
  checks of an identifier, so it's the last result of each, also of a check that another check's run found no rows
  for. The checks of a webhook's alert (not of a run error's) then have their `previous_result` and `previous_metric`
  (`null` without one); a check whose metric changed (e.g. missing data after failing its thresholds) has changed too.
  Both need `result_table`, which the run reads (one query, of all its rows of the checks' metrics and tables: on
  BigQuery, billed by the bytes of those columns); if it can't be read, that's logged and the alert takes each result
  as changed
  ([#630](https://github.com/ottogroup/koality/issues/630)):

  ```yaml
  defaults:
    result_table: dqm_results
    alerts:
      - type: slack
        url: ${SLACK_WEBHOOK_URL}
        on: [fail, error, recovered]
        changes: true             # a failure once, not every run until it's fixed
        required: true            # koality run exits with 3 if it can't be sent
      - type: webhook
        url: ${PAGER_URL}
        on: [error]               # every run, as without changes
  ```

- **Failures to send:** a webhook that answers `429` (rate limited) or a `5xx`, or can't be reached, is tried again,
  three times in all: after its `Retry-After` (up to 5 seconds) or after 1, then 3 seconds; not one that was sent the
  alert but didn't answer (it may have taken it), nor a TLS error such as an untrusted certificate. An alert is given
  up after 30 seconds in all (10 to connect, and for each read), however slowly the webhook answers; only the start
  of an error's body is read, for 2 seconds at most. A webhook that fails, after its last try, is logged as an
  error, with its status and up to 200 characters of its reason and of its body, its URL and a proxy's credentials
  (`HTTP_PROXY`'s or `HTTPS_PROXY`'s `user:password`) masked, or that it timed out or its answer isn't HTTP,
  without the answer; the run's result and report stay as they are. It isn't sent again by a later run: with
  `changes: true`, the next run finds the new failure's result unchanged and sends nothing about it. So give such an
  alert `required: true`: if it had something to send but couldn't send it, `koality run` exits with
  [`3`](#exit-codes), also with `--exit-zero`, so that the scheduler reports the failed run (a run that errored
  exits with `2` as before; in Python, `CheckExecutor.alert_failed` is `True`). Or add an alert without `changes`
  (e.g. to a pager, `on: [error, fail]`) where no failure may be missed
  ([#869](https://github.com/ottogroup/koality/issues/869)).
- **Markup:** names and values from the data are shown as they are: a Teams card has their Markdown characters
  escaped and a `{{` (a date or time function) broken with a zero-width space, a Slack message their `*`, `_` (other
  than within a word), `~` and backticks set apart with a zero-width space, as Slack has no escape for them, besides
  `&`, `<` and `>`.
- **Trial runs:** `koality run --no-alerts` (`CheckExecutor(config, send_alerts=False)`) sends none.
- **Values of the data:** a message has the check's diagnostics, e.g. the values that didn't match, which may be
  personal data ([Personal data](#personal-data)). With `include_values: false`, the alert has no
  diagnostics, error texts or identifiers, but still the measured values
  ([Alerts without values](#alerts-without-values)).

### Alerts without values

With `include_values: false` (the default is `true`), an alert has no diagnostics, error texts or identifiers. It isn't
the full message with parts cut out: it's made of the fields below alone, for Slack, Teams and webhooks, and for the
alert about a run's error. The log, `log_path` and the reports keep the full messages
([#740](https://github.com/ottogroup/koality/issues/740)).

```yaml
defaults:
  alerts:
    - type: slack
      url: ${SLACK_WEBHOOK_URL}
      include_values: false
```

```text
❌ koality: customers
10 checks: 2 passed, 7 failed, 1 errored.
• No data in returns on 2024-01-10 (6 checks)
• customers, check 0 (RegexMatchCheck): Metric email_regex_match_ratio failed on 2024-01-10 for customers. Value 0.9800 is not between 1.0 and inf.
• customers, check 1 (AverageCheck): Metric age_avg errored on 2024-01-10 for customers (see the run's log)
```

| | With `include_values: false` |
|---|---|
| **Sent** | the configuration's name; per check its bundle and position, type, metric name, table, column, date, result, **measured value** and thresholds, and with `changes` or `recovered` its last result and metric; the counts; in a webhook's report also the run's and the checks' times and the koality version; for a run's error, its type |
| **Not sent** | the check's own message (so its `extra_info` and `date_info` too; missing data's line names only the table and the date), an error's text, diagnostics (`rows`, `keys`, `query`), and **identifiers** (e.g. `customer_id=4711`), also those only in the configuration |

A webhook's report keeps its fields: a check's `identifier` and `diagnostics` are `null`, its `message` is the line
above. Without identifiers, the results of a check with an identifier filter's
[`each`](identifier_filters.md), e.g. one per shop, are lines that don't say which shop failed: the run's log, its
report or `result_table` does.

Two things sent can still tell something about a person, as koality can't know what they mean:

- The **measured value** is a number such as a share or a count, but a `MaxCheck`'s or `MinCheck`'s (often a
  `QuantileCheck`'s, or a `CustomSqlCheck`'s) is the number of a row, e.g. the highest salary; any aggregate of a
  single row is, too. The thresholds of `adaptive_thresholds` come from earlier ones.
- **Names from the configuration** are sent as written there, so keep personal data out of names, tables (e.g. a file's
  path), columns and dates.

## Personal data

koality reads your data where it is, but a failed check reports some of it: with [diagnostics](#diagnostics), which
are on by default (`sample_size: 10`), its message lists up to 10 of the values that made it fail, e.g. the e-mail
addresses a `RegexMatchCheck` didn't match, the customer ids a `ValueSetCheck` didn't find in its set or a
`DuplicateCheck` found twice, or the names a `StringLengthCheck` found too long. For the columns checked most, these
are often personal data. They go wherever the message goes:

- the run's log (stderr: the CI job's or scheduler's log, kept as long as it keeps it), and the
  [`log_path`](#the-log-file) file;
- the [reports](#reports) (`--format json`, `junit`, `markdown`), e.g. a job summary or a pull request comment,
  with the failing rows' keys and an errored check's query (with the filters' values);
- the [alerts](#alerts), unless they have `include_values: false`: Slack and Teams, a third party, get the messages of the checks with a result in the
  alert's `on`; a `webhook` gets the JSON report too, of **every** check of its bundles whatever its `on`, with each
  check's `diagnostics`: the `rows` listed, the failing rows' `keys` (with [`key_columns`](#the-failing-rows-keys))
  and, for an errored check, its `query` with the filters' values;
- with [`keys_table`](#the-keys-table), up to `keys_limit` (10,000) key values of the failing rows per check, in a
  table koality only appends to.

Besides the diagnostics, values of the data can be in the filters' values (in an identifier such as `customer_id=4711`,
also in `result_table`, in `koality explain` and in the queries `verbose` logs), in an error's text (DuckDB quotes a
value it can't convert, e.g. `Could not convert string 'jane.doe@example.org' to INT32`), and in what
`koality init --table` writes (a proposed `ValueSetCheck`'s set of the column's values).

To keep them out:

- `diagnostics: false` (short for `enabled: false`) in the `defaults`, a bundle's `defaults` or on a check of a
  personal column: its message then says only the value and the thresholds (e.g. the share of rows not matching);
- no `key_columns` (and no `keys_table`) for checks whose keys are personal, e.g. a customer id;
- [`include_values: false`](#alerts-without-values) on an alert: it then has no diagnostics, error texts or
  identifiers, while the log and the reports keep them. The measured values are still sent, also a `MaxCheck`'s or
  `MinCheck`'s, which is a value of the data.

Keep in mind that `keys_table` and `log_path` with `log_mode: append` only grow: koality never deletes from them, so
delete or rotate them as your retention rules say (e.g. a scheduled `DELETE ... WHERE INSERT_TIMESTAMP < ...`, or
`logrotate`).

## Exit codes

`koality run` reports the outcome through its exit code, so it can gate CI jobs and orchestrator tasks:

| Code | Meaning                                                                                                   |
|------|-----------------------------------------------------------------------------------------------------------|
| `0`  | All checks passed, or only warned (`severity: warning`, or `missing_data: warn`).                         |
| `1`  | At least one check failed: its value is outside its thresholds, or its data is missing.                   |
| `2`  | At least one check errored (e.g. its query failed), the configuration or database setup is invalid, a table is missing (except for a `SchemaCheck` without a `database_accessor`, which fails as `table_exists`), or data could not be loaded from the `database_accessor` database. |
| `3`  | An alert with [`required: true`](#alerts) had something to send but couldn't send it (the checks may also have failed: see the log or report), unless the run exits with `2`. |
| `130`| The run was interrupted (e.g. Ctrl-C or SIGINT).                                                       |
| `143`| The run was stopped by SIGTERM (e.g. `docker stop`, a Kubernetes pod's termination, an orchestrator's timeout): as on SIGINT, the running query is interrupted and `log_path` says `INTERRUPTED`. |

Checks with `monitor_only: true` or `severity: warning` never fail a run because of their thresholds, but missing
data still fails it (unless their [`missing_data`](checks/index.md#missing-data) is `warn` or `pass`) and errors still
count. This matches `CheckExecutor.check_failed` and
`CheckExecutor.check_errored` in Python, which are both `True` after a `run()` that raised before its checks had
results; the reason is the exception, not in `get_failed_checks_msg()`. A warning's `WARN` sets
`CheckExecutor.check_warned` instead.

Use `--exit-zero` to exit with `0` even if checks fail or error. Configuration, database setup, data loading
(e.g. a missing table) and result persistence (`result_table`) errors still exit with `2`, and an alert with
`required: true` that couldn't be sent with `3`.

## Failure messages and the log file

Each check that fails or errors gets a message, which koality logs, e.g.:

```text
ALL: Metric customer_id_null_ratio failed on 2024-01-09 for orders. Value 0.3300 is not between -inf and 0.0.
```

It starts with the identifier (`ALL` without an identifier filter) and ends with the check's
[diagnostics](#diagnostics) and `extra_info`, if any. Missing data gives `No data in <table> on <date> for:
<identifiers>` (`... on <date> (warning) for: ...` with `missing_data: warn`), which lists every identifier without
data, and a missing table found by a check's query (e.g. a
`SchemaCheck`'s) `Table <table> not found for: <identifiers>`.

### The log file

Set `defaults.log_path` to also write the messages to a file after the run, e.g. for a CI job to upload. It's meant
to be read; for tools, `koality run --format json --output <file>` writes the [report](#reports) of every check.

A run writes a block: a header line, then the messages, sorted, a line each (a message spans several lines only if
its diagnostics or `extra_info` do), UTF-8, every line ending with a newline:

```text
2026-12-06T18:02:11Z koality "orders": FAIL (12 checks, 2 failed, 0 errored)
ALL: Metric customer_id_null_ratio failed on 2024-01-09 for orders. Value 0.3300 is not between -inf and 0.0.
No data in returns on 2024-01-09 for: shop=S1, shop=S2
```

The header has the time (UTC), the configuration's `name` and the run's result, as its exit code says it (a run
whose checks ran but whose `result_table` can't be written exits with 2, but its header has its checks' result):

| Result | Exit code | Header |
|---|---|---|
| all checks passed | `0` | `PASS (<n> checks)` |
| a check with `severity: warning` crossed its thresholds (or one with `missing_data: warn` had no data), none failed or errored | `0` | `WARN (<n> checks, <warned> warned)` |
| a check failed (also missing data) | `1` | `FAIL (<n> checks, <failed> failed, <errored> errored)`, and `, <warned> warned` if one did |
| a check errored | `2` | `ERROR (<n> checks, <failed> failed, <errored> errored)`, and `, <warned> warned` if one did |
| the run stopped before its checks had results, e.g. `database_setup` failed or a table couldn't be fetched | `2` | `ERROR: the run failed with <error type> before its checks had results (see the run's log)`, without messages |
| a run of several days (`--from/--to`) failed on a day, after checks had results | `2` | `ERROR: the run failed with <error type> on <day>, after <n> checks had results (see the run's log)`, with their messages |
| a run of several days was interrupted on a day, after checks had results | `130` (`143` by SIGTERM) | `INTERRUPTED: the run was interrupted on <day>, after <n> checks had results`, with their messages |
| the run was interrupted writing its checks' results | `130` (`143` by SIGTERM) | `INTERRUPTED: the run was interrupted after <n> checks had results, writing them`, with their messages |
| the run was interrupted before its checks had results | `130` (`143` by SIGTERM) | `INTERRUPTED: the run was interrupted before its checks had results` |

The error's type only: its text may repeat `database_setup`'s variables, e.g. a password, which the run's log masks.
A run whose configuration can't be loaded doesn't know its `log_path` and writes nothing.
A `log_path` that can't be written (its directory doesn't exist or can't be written, or it's a directory) stops the
run before its checks (exit code `2`), and `koality validate --connect` reports it; a file that can't be written after
the checks ran fails the run with `Could not write the log file` ([#556](https://github.com/ottogroup/koality/issues/556)).
`koality validate --connect` and `koality explain --connect` don't run the checks and never write the file; in Python,
create a `CheckExecutor` that won't run the checks (e.g. to call `find_missing_columns()`) with `writes_log=False`, so
that a failing `database_setup` doesn't replace the latest run's file.

`defaults.log_mode` says how runs write the file:

- `overwrite` (the default): the file holds the latest run's block. A run without failed, errored or warning checks
  removes it instead, so it exists exactly when the latest run had failures or warnings, or stopped with an error.
- `append`: every run appends its block (also one without failures, as `PASS`), after a blank line, so the file is
  the history of the runs. koality never shortens or removes it; rotate it with a tool such as `logrotate`. Runs
  that may overlap (e.g. two schedules) need a file each, as their blocks aren't written under a lock.

The path is relative to the working directory, and its directory must exist: a file that can't be written after the
checks ran fails the run (exit code 2), one that can't be written for a run that stopped before is only logged.

## Diagnostics

When a check fails, koality runs one more query on the check's data (the rows it read; with a `database_accessor`,
those already fetched from the source) to show what made it fail, e.g. the values that aren't in the set:

```text
ALL: Metric status_values_in_set_ratio failed on 2024-01-10 for orders. Value 0.8600 is not between 1.0 and inf.
Values not in the set: 'lost' (8), NULL (6).
```

(one line in the log). Each value is followed by its number of rows; the most frequent come first (for `MaxCheck` and
`MinCheck` the most extreme values, for `OccurrenceCheck`'s `min` the rarest; `IqrOutlierCheck` lists them by value).
A message shows a text of more than 40 characters as its first 39 and `…`; the diagnostics of a [report](#reports) or
an [alert](#alerts) list a value of the data (`rows`, `keys`) of more than 1,000 characters as its first 999 and `…`
(a BLOB of more than 1,000 bytes as its first 997 and `...`), so that large values (e.g. documents) don't make it too
large to send. The results' `DIAGNOSTICS` (in Python) have them whole.

| Check | Diagnostics |
|---|---|
| `ValueSetCheck` (and the deprecated `ValuesInSetCheck`), `RollingValuesInSetCheck` | `values_in_set`: the values not in the set (NULL included), over the check's rows, or with `reference_days` the day's values that didn't occur before (NULL included); `set_in_values`: the set's values that don't occur, or with `reference_days` the days before's values that don't occur on the day, with their rows before. Above `upper_threshold`, the others |
| `DistinctRatioCheck` | the repeated values; none above `upper_threshold` |
| `DateGapCheck` | the days without rows (with `min_rows`: with fewer, and their rows), the earliest first |
| `RegexMatchCheck` | the values not matching the pattern (NULL included); above `upper_threshold`, those matching it |
| `DuplicateCheck` | the repeated values (NULL included: NULLs count as duplicates), or with `check_columns` the repeated combinations (a column named `count` shown as `count_1`, next to the rows' count); none below `lower_threshold` |
| `NullRatioCheck` | the NULL rows per identifier, with an identifier filter covering all identifiers (`value: "*"`); below `lower_threshold`, the non-NULL rows |
| `OccurrenceCheck` | `max`: the values occurring more often than `upper_threshold`; `min`: less often than `lower_threshold` |
| `MaxCheck`, `MinCheck` | the values above `upper_threshold`, below `lower_threshold` |
| `StringLengthCheck` | `max`: the values longer than `upper_threshold`; `min`: shorter than `lower_threshold` |
| `RangeRatioCheck` | the values outside the range (NULL included); above `upper_threshold`, those in it |
| `IqrOutlierCheck` | the checked day's values outside the computed bounds |
| `DriftCheck` | `psi` without `bins`: the values whose share changed the most, with their share and reference share |
| `SchemaCheck` | the expected columns missing or of another type, with their expected and actual type; then the unexpected or forbidden columns, with their actual type |
| `ReconciliationCheck` | both aggregates, `left` and `right` |
| `RowDiffCheck` | the differing keys (NULL first) with the compared columns that differ, or the table a key is only in (with `count_missing`); none below `lower_threshold` |
| `ConditionCheck` | with `columns`, the most frequent combinations of their values among the rows not meeting the condition; above `upper_threshold`, among those meeting it |
| every check, on an error | the check's query and the error (in the result, not in the message), described as `The check's query failed`, or `The check errored` if the query ran but its result can't be checked (e.g. a value that isn't a number) |

The other checks (e.g. `CountCheck`, `MatchRateCheck`) have none: their value says it all. A passing check runs no
extra query, and if the diagnostics query fails, the check's result stays as it is.

The listed values are values of your data, which may be personal (e-mail addresses, customer ids, names): they go to
the log, `log_path`, the reports and the alerts. Turn diagnostics off for such columns; see
[Personal data](#personal-data).

### The failing rows' keys

With `key_columns` (e.g. `[order_id]`), a failed check whose rows fail one by one also lists the keys of up to
`sample_size` failing rows, ordered by the keys (NULL first), to find them in the data:

| Check | Failing rows |
|---|---|
| `NullRatioCheck` | the NULL rows; below `lower_threshold`, the non-NULL rows |
| `RegexMatchCheck`, `ValueSetCheck` (`values_in_set`; also the deprecated `ValuesInSetCheck`), `RangeRatioCheck` | the rows whose value doesn't match, isn't in the set (with `reference_days`: the day's rows whose value didn't occur before) or is outside the range (NULL included); above `upper_threshold`, those whose value does or is |
| `RollingValuesInSetCheck` | the same, over its window (the days before included) |
| `DuplicateCheck` | the rows whose value (or with `check_columns`, combination) is repeated, and with one column the NULL rows; none below `lower_threshold` |
| `ConditionCheck` | the rows not meeting the condition (a NULL one included); above `upper_threshold`, those meeting it |

With a `database_accessor`, the key columns are fetched with those checks' columns; one the table doesn't have isn't
fetched (a warning in the log, and `keys_error` for its checks, never another column's values), so it doesn't stop the
run. `koality validate --connect` reports one the table doesn't have as a problem (exit 2), though the run only warns.
A missing key column leaves out all of its checks' keys, also those of the columns the table has. A check's own `diagnostics` replaces the defaults' as a whole, so it
needs its own `key_columns`. The keys are in the result's `DIAGNOSTICS` as `keys` (`keys_error` if their query failed),
in the JSON report, and in the JUnit and Markdown reports under the failure's message, but not in the message itself. To
save all failing rows' keys, set [`keys_table`](#the-keys-table).

In Python, a failed (or errored) check's result has them under `DIAGNOSTICS`, e.g.
`{"description": "Values not in the set", "rows": [{"value": "lost", "count": 8}, {"value": None, "count": 6}]}`
(`{"description": ..., "query": ..., "error": ...}` for an error; without `query` if what the check reads couldn't
be read at its source, e.g. a side in another database), with `"keys": [{"order_id": 17}, ...]` for
[`key_columns`](#the-failing-rows-keys). They aren't written to `result_table`, whose
columns stay the same. A failed check's `crossed` attribute says which threshold its value crossed (`"lower"` or
`"upper"`; None for a NULL value).

Configure them like any check option, in the `defaults`, a bundle's `defaults` or a check (a check's `diagnostics`
replaces the defaults' as a whole):

```yaml
defaults:
  diagnostics:
    enabled: true     # default
    sample_size: 10   # how many values to list (default)
    key_columns: [order_id]   # also list the failing rows' keys (optional)
check_bundles:
  - name: orders
    checks:
      - check_type: NullRatioCheck
        table: orders
        check_column: customer_id
        upper_threshold: 0.05
        diagnostics: false   # short for enabled: false
```

