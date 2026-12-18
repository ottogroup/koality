# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Types of changes:

- `Added` for new features.
- `Changed` for changes in existing functionality.
- `Deprecated` for soon-to-be removed features.
- `Removed` for now removed features.
- `Fixed` for any bug fixes.
- `Security` in case of vulnerabilities.

## [Unreleased]

### Added

- `koality validate`, `explain` and `run` warn of a check that can't fail, whatever the data's values, as its thresholds
  include every value it can have, e.g. a share's `upper_threshold: 1` (meant: `lower_threshold: 1`) or a count's
  `lower_threshold: 0` (`Config.warnings()`); the configuration stays valid
  ([#866](https://github.com/ottogroup/koality/issues/866))
- They also warn of a declared variable's `${NAME}` in a key that doesn't take the `variables` (e.g. a `value_set`),
  which stays as it is, and of a file or directory that an `include` pattern matches but leaves out, as it's a symlink
  out of the configuration's directory ([#870](https://github.com/ottogroup/koality/issues/870))
- An alert's `required: true` makes `koality run` exit with the new code `3` if the alert had something to send but
  couldn't send it (e.g. its webhook can't be reached), also with `--exit-zero`, so that the scheduler reports the
  run; a run that errored still exits with `2` (`CheckExecutor.alert_failed` in Python). With `changes: true`, a new
  failure whose alert couldn't be sent isn't sent by the next run, which finds it unchanged. The default stays
  `false`: a failure to send is only logged ([#869](https://github.com/ottogroup/koality/issues/869))
- An alert's `include_values: false` keeps values of the data out of it, for Slack, Teams and webhooks: no diagnostics,
  error texts or identifiers, only the checks' names, tables, columns, dates, results, measured values (a `MaxCheck`'s
  or `MinCheck`'s is a value of the data) and thresholds. The default stays `true`
  ([#740](https://github.com/ottogroup/koality/issues/740))
- A configuration's `variables` (`${NAME}` with a default, or none) and `--var NAME=value` (`koality run`, `validate`,
  `explain`, `print`, `setup`; `Config.from_yaml(variables=...)`): one configuration for dev and prod schemas or
  datasets. Substituted before validation in tables, accessors, `result_table`, `keys_table`, `schema_table`,
  `log_path`, a check's SQL, filter values and `database_setup`; not secret, so shown and written as substituted
  (`-dsv` stays for secrets). An undeclared `${NAME}` or `--var` is a configuration error; a configuration without
  `variables` is read as before ([#628](https://github.com/ottogroup/koality/issues/628),
  [#856](https://github.com/ottogroup/koality/issues/856))
- `SchemaCheck` takes `expected: previous`: the table's columns at the last run, which each run appends to the new
  `defaults.schema_table` (`keys_table`'s columns, the columns as JSON in `KEYS`), so a column `added`, `removed` or
  `retyped` since counts (`on`), without listing the columns ([#631](https://github.com/ottogroup/koality/issues/631))
- `adaptive_thresholds` take a `period` (as `RelChangeCheck`'s), e.g. 7: only the same weekday before the check's
  date makes up its history, so data with a weekly pattern doesn't fail every weekend; `window_days` then defaults to
  28 such days (28 × `period`), `min_history` counts them (by default 7, or `window_days // period` if fewer), and
  `koality explain` shows it ([#629](https://github.com/ottogroup/koality/issues/629))
- Alerts with `changes: true` list only the checks whose result isn't their last one in `result_table`, so a known
  failure isn't sent again every run, and `on: [recovered]` lists the checks that pass again; a webhook's checks
  then have their `previous_result` and `previous_metric`. `Backend.read_latest` reads each check's latest row
  ([#630](https://github.com/ottogroup/koality/issues/630))
- `SECURITY.md`, how to report a vulnerability privately and the supported versions, and the docs' "Security model":
  a configuration is code; only plain `koality validate` may run on a configuration from others, e.g. a pull
  request's, in a job without secrets ([#745](https://github.com/ottogroup/koality/issues/745))
- The results page's "Personal data": a failed check's diagnostics list values of the data, which go to the log,
  `log_path`, the reports and the alerts, and `keys_table` keeps failing rows' keys; how to keep them out
  ([#740](https://github.com/ottogroup/koality/issues/740))
- `CheckExecutor.close()` and `with CheckExecutor(config) as executor:` close the connection the executor created,
  with what its `database_setup` attached, so another executor of the configuration can attach the same files; a
  connection passed in stays open. `koality validate --connect`, `explain --connect` and the Python examples use it
  ([#691](https://github.com/ottogroup/koality/issues/691))
- `CheckExecutor(progress=...)` and `koality run --progress/--no-progress` show or hide the progress bar of the
  checks ([#692](https://github.com/ottogroup/koality/issues/692))
- `koality.exceptions` has `ConfigError` (also a `ValueError`), `ConfigSyntaxError` (also of PyYAML's error's type),
  `ConfigValidationError` (also pydantic's `ValidationError`) and `DatabaseSetupError` (a `DatabaseError`, also of
  DuckDB's error's type), each with the message of the error it replaces, which is its `__cause__`; the
  getting-started guide lists what each call raises ([#693](https://github.com/ottogroup/koality/issues/693))
- An identifier filter's `each: true` gives a check a result per value of its list (e.g. per shop), as if the check were
  written once per value: each value is compared to the thresholds alone, has its own row in `result_table` and
  `keys_table`, its own `adaptive_thresholds` history and alert line, and a value without rows has missing data. One
  line in the `defaults` fans out every check; reports keep the check's `bundle` and `index` for each of its results,
  told apart by their `identifier`. With `aggregate_at_source`, checks differing only in their identifier filter's value
  share one query at the source, with a row per value (`GROUP BY`), also when written one by one. Each created check has
  its place in the config, `DataQualityCheck.origin` (bundle, its position, index), which replaces
  `CheckExecutor.check_positions` (new in this release) ([#538](https://github.com/ottogroup/koality/issues/538))
- `each: true` with `value: "*"` on an identifier filter gives a check a result per distinct value of its column in the
  checked day's rows, found as it runs, NULL as a value of its own (`shop=NULL`, selecting `IS NULL`): a new shop is
  checked from its first day, each value with its own `result_table` row, `keys_table` rows, `adaptive_thresholds`
  history and alert line. More values than `max_identifiers` (default 100) give the check one `ERROR` naming how many.
  The values come from the fetched rows, or with `aggregate_at_source` from one `GROUP BY` query of the aggregates;
  `--from/--to` find each day's, `koality explain` shows their query and `validate --connect` binds it. Adaptive
  thresholds are now set once the checks' data is staged ([#538](https://github.com/ottogroup/koality/issues/538))
- `koality run --from/--to` runs the checks once per day of a range, oldest first, in one call (backfills, the
  history of `adaptive_thresholds`): each day moves the date filters to it and relative dates by as many days, and its
  results are written before the next day runs, so its adaptive thresholds read them. One `database_setup`, report,
  alert and `log_path` block of all days, and the worst day's exit code. `CheckExecutor.run(days)` and
  `executor.day_configs` do the same in Python ([#539](https://github.com/ottogroup/koality/issues/539))
- `adaptive_thresholds.exclude_failed`: leave the days whose result was `FAIL` or `WARN` (e.g. an anomaly the
  thresholds caught) out of a check's history, so that one anomaly doesn't widen its `zscore` thresholds for the next
  `window_days` days; off by default. A backend's `read_results` returns each row's `RESULT` too: `HISTORY_COLUMNS`
  has it, so a third party's backend that zips its own SELECT with it selects `RESULT` before `INSERT_TIMESTAMP`
  ([#558](https://github.com/ottogroup/koality/issues/558))
- Databricks through a SQL warehouse, with the community `databricks` extension, is documented next to the Delta route
  (with when to use which): it attaches a catalog that koality's default backend reads, with the fetch query's columns
  and filters sent to the warehouse, for what only Databricks' engine serves (views, masked tables, other formats).
  Not tested against Databricks: opt-in live tests (`tests/live_databricks/`, `poe test_databricks_live`) need a
  workspace ([#572](https://github.com/ottogroup/koality/issues/572))
- Snowflake: the docs say which day a `TIMESTAMP_LTZ` or `TIMESTAMP_TZ` value may belong to (the session's or its
  offset's in Snowflake, the UTC day in DuckDB) and how to make them agree, and the opt-in live tests have a test of
  it; not verified against Snowflake ([#574](https://github.com/ottogroup/koality/issues/574))
- `koality run --bundle/--check-type/--tag/--exclude-tag` runs some of the checks (e.g. an orchestrator task per
  table, or the expensive checks nightly): only they are fetched for, run, written, reported and alerted about, with
  their positions in the configuration; an unknown bundle or tag, or a selection without checks, exits with 2. A
  check's `tags` (also from the `defaults`, a check's own replace them) select it, in `koality explain` too
  ([#537](https://github.com/ottogroup/koality/issues/537))
- `koality` commands stop on SIGTERM (e.g. `docker stop`, a Kubernetes pod's termination, an orchestrator's
  timeout) as on SIGINT: the running query is interrupted, `log_path` says `INTERRUPTED`, and `koality run` exits with
  143 instead of being killed with an earlier run's log file. Both signals now also interrupt the query DuckDB may
  otherwise let run on ([#563](https://github.com/ottogroup/koality/issues/563))
- `result_accessor`: the attached database `result_table` and `keys_table` are in, if not `database_accessor`'s. Its
  backend writes them and reads `result_table`'s history for adaptive thresholds, so a BigQuery or Snowflake source,
  which takes every table name as its own, can stay read-only while the results go to e.g. a DuckDB file
  ([#561](https://github.com/ottogroup/koality/issues/561))
- ClickHouse, through the community `clickhouse_scanner` extension, is documented (secret, `ATTACH`, names, result
  tables, how NULLs, times and `FixedString` arrive) and tested: the contract suite against emulated services runs
  every check type against ClickHouse 25.8 and writes `result_table` and `keys_table` to it. It works through the
  default backend ([#568](https://github.com/ottogroup/koality/issues/568))
- Oracle, through the community `oracle_scanner` or `oracle` extension, is documented and tested: the contract suite
  against emulated services runs every check type with both against Oracle Free 26ai and writes `result_table` and
  `keys_table` to it, an open threshold as NULL. CI also checks values where Oracle differs from DuckDB: empty strings
  as NULL, padded `CHAR`, a session comparing text linguistically, a `NUMBER` without precision
  ([#571](https://github.com/ottogroup/koality/issues/571))
- Amazon Redshift, through AWS's `redshift` extension: a `RedshiftBackend` for a handle it attaches, which isn't a
  catalog, so koality sends its queries to Redshift through `redshift_query`, in Redshift's SQL (a `?` in a literal as
  `CHR(63)`, which the driver would read as a parameter marker): only the needed rows and columns are fetched,
  `result_table` and `keys_table` are written there, and column types come from `SVV_ALL_COLUMNS`.
  `aggregate_at_source` computes nothing in Redshift, whose `AVG` keeps a `DECIMAL`'s scale (a backend's new
  `aggregates_like_duckdb`). Not tested against Redshift: opt-in live tests (`tests/live_redshift/`,
  `poe test_redshift_live`) need an AWS account ([#567](https://github.com/ottogroup/koality/issues/567))
- `window_days`: a check of a column's values or statistics (e.g. a `NullRatioCheck`, `SumCheck` or `ValueSetCheck`
  with a `value_set`) computes its value over a window of that many days, the date filter's day included, instead of
  the day's rows alone; its metric name ends in `_<window_days>d`. Not for a `CountCheck` or the checks with a window
  of their own ([#479](https://github.com/ottogroup/koality/issues/479))
- DuckLake is tested: every test run runs every check type against a DuckLake (metadata in a DuckDB file, data in a
  local directory) and writes `result_table` and `keys_table` to it; the docs have a DuckLake setup page
  ([#446](https://github.com/ottogroup/koality/issues/446))
- Delta tables in a Unity Catalog (Databricks or Unity Catalog OSS), attached through DuckDB's `unity_catalog` and
  `delta` extensions, are documented (secrets, `DEFAULT_SCHEMA`, platforms) and tested: the contract suite against
  emulated services (`poe test_services`) runs every check type against Unity Catalog OSS 0.7.0 and writes
  `result_table` and `keys_table` to it as managed Delta tables. They work through the default backend; Databricks
  itself isn't tested ([#449](https://github.com/ottogroup/koality/issues/449))
- `RelChangeCheck`: the relative change of a day's aggregate (`count`, `distinct_count`, `sum`, `avg`, `min` or
  `max`) of a column from the average of the `rolling_days` days before, optionally of every `period`th day only
  (e.g. 7, the same weekday); from an average of 0, a change to anything but 0 is infinite
  ([#451](https://github.com/ottogroup/koality/issues/451))
- `LagCheck`: a quantile of the time from `start_column` to `end_column` of each row (e.g. from an event to its
  load), in `minutes`, `hours` or `days`; a timestamp without a time zone is read as UTC, a `TIMESTAMPTZ` as its
  instant, in any session time zone ([#456](https://github.com/ottogroup/koality/issues/456))
- Snowflake, through the community `snowflake` extension (with the ADBC Snowflake driver, installed separately): a
  `SnowflakeBackend` for a database it attaches with a `SECRET`. The extension's catalog is read-only and fetches whole
  tables, so koality sends its queries to Snowflake through `snowflake_query`, in Snowflake's SQL: only the needed rows
  and columns are fetched, `aggregate_at_source` computes in Snowflake, `result_table` and `keys_table` are written
  there, and column types come from `INFORMATION_SCHEMA`. Not tested against Snowflake: opt-in live tests
  (`tests/live_snowflake/`, `poe test_snowflake_live`) need an account
  ([#448](https://github.com/ottogroup/koality/issues/448))
- `ValueSetCheck`: a column against a set of values, with a required `direction` and one of two sets: a fixed
  `value_set` or the column's values of the `reference_days` days before the checked day. `values_in_set` is the
  share of the day's rows whose value is in the set (with a `value_set`, what `ValuesInSetCheck` checks, under the
  same metric name; with `reference_days`, the rows whose value isn't new, `<column>_known_values_ratio`);
  `set_in_values` the share of the set's distinct values that occur on the day (`<column>_expected_values_ratio`; with
  `reference_days`, `<column>_reference_values_ratio`), so a shop, country or source system that stops arriving fails
  it, with `reference_days` without a list of them. A failed check lists the values that are missing or not in the
  set. All but `reference_days` with `values_in_set` are computed at the source with `aggregate_at_source`.
  `koality init` proposes a `ValueSetCheck` ([#452](https://github.com/ottogroup/koality/issues/452))
- `DistinctRatioCheck`: a column's distinct values divided by its values (NULLs left out), e.g. 1 for a key; unlike a
  distinct count, its thresholds don't follow the day's volume. Computed at the source with `aggregate_at_source`
  ([#457](https://github.com/ottogroup/koality/issues/457))
- `DateGapCheck`: the number of days without rows (or with fewer than `min_rows`) in a window of `window_days` up to
  the checked day, e.g. from a failed backfill or a dropped partition, which the checks of a day don't notice once its
  day has passed. A failed check lists the days. Like a `FreshnessCheck`'s latest value, only the rows per day are
  read, fetched from the source with a `database_accessor`, not the window's rows
  ([#453](https://github.com/ottogroup/koality/issues/453))
- MySQL and MariaDB are tested: the services suite runs every check type against MySQL 8.4 and MariaDB 11.4 and
  writes results to them; the docs have a setup page ([#447](https://github.com/ottogroup/koality/issues/447))
- SQL Server is tested: the services suite runs every check type against SQL Server 2022 through the community `mssql`
  extension, and writes results and failing keys to it; the docs have a setup page
  ([#450](https://github.com/ottogroup/koality/issues/450))
- `RowDiffCheck`: the share of keys whose rows differ between two tables in their `compare_columns` (NULL-safe),
  joined on `join_columns`, e.g. a migrated or loaded table against its source; `count_missing` counts the keys in
  only one table too. A failed check lists the differing keys with the columns that differ, and appends them to
  `keys_table`. Like a `ReconciliationCheck`, it takes per-table filters and a table in another database
  (`left_accessor`/`right_accessor`), whose rows are read there
  ([#454](https://github.com/ottogroup/koality/issues/454))
- A `cast` option for checks of one table: `TRY_CAST(column AS type)` wherever the check reads a column, e.g. text
  dates or numbers in a staging table; a type alone (`cast: DATE`) for the checked column, or a mapping of columns to
  types, merged key by key from the defaults. Filter columns aren't cast, and a cast column's metric name says its
  type (e.g. `amount_as_decimal_18_2_range_ratio`). With `aggregate_at_source`, a cast check is computed at a source
  DuckDB reads, but from fetched rows for BigQuery, whose `SAFE_CAST` converts some text otherwise; a
  `FreshnessCheck`'s latest value is read with it there
  ([#455](https://github.com/ottogroup/koality/issues/455))
- The MySQL docs say how a `TIMESTAMP` is read on a server whose time zone isn't UTC (as the connection's local time)
  and recommend `SET mysql_session_time_zone = '+00:00'` before the `ATTACH`, which the services suite tests
  ([#485](https://github.com/ottogroup/koality/issues/485))
- `koality init --table ... --no_date_column` profiles all rows of a table though it has a date column (e.g. a
  dimension table's `created_at`), with no date filter ([#560](https://github.com/ottogroup/koality/issues/560))
- Files on Azure Blob Storage and Google Cloud Storage, and Delta tables at a path (outside Unity Catalog), have a docs
  page with their secrets and recipes: a view per table with `database_accessor: memory`, and for Delta also an
  attached table, which is named like its attachment and needs results in an attachment of their own. Every test run
  runs every check type against Delta tables in a directory, and the contract suite against emulated services against
  Parquet files on Azurite and fake-gcs-server, where it also pins that a date filter reads only its hive partition
  ([#570](https://github.com/ottogroup/koality/issues/570), [#573](https://github.com/ottogroup/koality/issues/573))
- `missing_data` (a check's, or in the defaults): what filters that select no rows give. `fail` (the default, as
  before) fails as `data_exists`; `warn` makes it a `WARN` that doesn't fail the run; `pass` runs the check on no
  rows: a `CountCheck`, `RelCountChangeCheck`, `CustomSqlCheck`, `ReconciliationCheck` or `RowDiffCheck` compares its
  value (e.g. a count of 0) with its thresholds, any other check passes without a value; a two-table check with rows
  in one table runs as usual (but a `MatchRateCheck` without rows on the left passes). So a count that should be 0,
  or a table that is empty by design on some days, can pass ([#569](https://github.com/ottogroup/koality/issues/569))
- `include`: bundles in files of their own, next to one file with the connection and the defaults. It takes paths or
  glob patterns relative to the including file, each file a bundle or a list of bundles, added to `check_bundles` in
  sorted order; the CLI (`-o`, `explain`, `validate`, `print`) and `Config.from_yaml(text, path)` read them as if
  written there, and a validation error names the files of its bundles
  ([#541](https://github.com/ottogroup/koality/issues/541))
- `drop_filters`: the names of the defaults' filters a check doesn't take, set on a check or in a bundle's defaults,
  e.g. the date filter for a table without its column; a check's own filter of a dropped name is its alone. A name
  that isn't a filter of the defaults is an error ([#549](https://github.com/ottogroup/koality/issues/549))
- `SchemaCheck`: `allow_extra_columns: false` counts each column of the table that isn't in `expected`, `forbidden`
  each column the table must not have (names with `*` and `?` as wildcards, e.g. `"*_ssn"`); the diagnostics list
  them after the expected ones ([#540](https://github.com/ottogroup/koality/issues/540))
- `RegexMatchCheck`: `format` instead of `regex_to_match`, one of `email`, `uuid`, `url`, `ipv4`, `ipv6`, `iso_date`
  and `iso_timestamp`, each a vetted pattern that DuckDB, BigQuery and Snowflake match alike; its metric is named
  `<column>_<format>_format_ratio` ([#542](https://github.com/ottogroup/koality/issues/542))
- Reports have the run's metadata and durations: the JSON report its `started_at` (UTC), `duration_seconds`,
  `koality_version` and `insert_timestamp` (of its rows in `result_table` and `keys_table`), and each check's
  `duration_seconds`; the JUnit XML a `time` per test case, suite and the run, and a suite's `timestamp`; the
  Markdown report the run's duration ([#566](https://github.com/ottogroup/koality/issues/566))
- A JSON Schema of the files `include` reads (a bundle or a list of bundles), for completion and validation in an
  editor: `koality schema --included` prints it, and the docs publish it as
  https://ottogroup.github.io/koality/bundle-schema.json next to the configuration's
  ([#641](https://github.com/ottogroup/koality/issues/641))
- `-o` sets an option that is a list of names (`tags`, `check_columns`, `columns`, `join_columns`,
  `compare_columns`, `forbidden`, `diagnostics.key_columns`, ...) from names separated by commas, as `drop_filters`,
  e.g. `-o check_bundles.orders.tags=nightly,slow` (or `[nightly, slow]`); an empty value is an empty list
  ([#636](https://github.com/ottogroup/koality/issues/636))
- An alert to a webhook that answers `429` or a `5xx`, or that can't be reached, is tried again, three times in all
  (after its `Retry-After`, up to 5 seconds, or after 1, then 3 seconds), within the alert's 30 seconds; another
  `4xx`, a TLS error or a webhook that was sent the alert but didn't answer isn't
  ([#674](https://github.com/ottogroup/koality/issues/674))
- The date filter's `format`, for a day column that isn't a date, timestamp or ISO text: a strptime format of its
  text or integer (`"%Y%m%d"` for `20240105`, `"%d.%m.%Y"`), or `epoch_s` / `epoch_ms`. Every check reads the day so,
  also in the fetch from a `database_accessor`, with `aggregate_at_source` and in a source's own SQL (BigQuery's
  `PARSE_DATETIME`, Snowflake's and Redshift's format elements). A date filter without one is as before
  ([#686](https://github.com/ottogroup/koality/issues/686))
- `time_zone`: the time zone of the run's days (an IANA name, e.g. `Europe/Berlin`), for `today`/`yesterday` (also of
  `--from/--to`), the results' `DATE` without a date filter, the DuckDB session's `TimeZone` while the checks run
  (set back after, also on a connection passed in), a FreshnessCheck's day and the timestamps without a time zone a
  FreshnessCheck or LagCheck reads. Without it, all of it is UTC, as before.
  BigQuery, Snowflake and Redshift, which compute days in their own SQL, refuse it for now
  ([#687](https://github.com/ottogroup/koality/issues/687))
- `-o` sets the configuration's own settings too: `name`, `database_setup`, `database_accessor`,
  `extension_directory` and `time_zone`, e.g. `-o database_accessor=prod_db` for another environment's database
  ([#700](https://github.com/ottogroup/koality/issues/700))
- An identifier filter's `each: true` gives a check a result per value of its list (e.g. per shop), as if the check were
  written once per value: each value is compared to the thresholds alone, has its own row in `result_table` and
  `keys_table`, its own `adaptive_thresholds` history and alert line, and a value without rows has missing data (the
  values without rows share their table's one `data_exists` row, as all missing data does,
  [#743](https://github.com/ottogroup/koality/issues/743)). One
  line in the `defaults` fans out every check; reports keep the check's `bundle` and `index` for each of its results,
  told apart by their `identifier`. With `aggregate_at_source`, checks differing only in their identifier filter's value
  share one query at the source, with a row per value (`GROUP BY`), also when written one by one. Each created check has
  its place in the config, `DataQualityCheck.origin` (bundle, its position, index), which replaces
  `CheckExecutor.check_positions` (new in this release) ([#538](https://github.com/ottogroup/koality/issues/538))
- A `cast` option for checks of one table: `TRY_CAST(column AS type)` wherever the check reads a column, e.g. text
  dates or numbers in a staging table; a type alone (`cast: DATE`) for the checked column, or a mapping of columns to
  types, merged key by key from the defaults. Filter columns aren't cast, and a cast column's metric name says its
  type (e.g. `amount_as_decimal_18_2_range_ratio`). With `aggregate_at_source`, a cast check is computed at a source
  DuckDB reads, but from fetched rows for BigQuery and Snowflake, which convert some text otherwise; a
  `FreshnessCheck`'s latest value is read with it there
  ([#455](https://github.com/ottogroup/koality/issues/455))
- `koality init` for several tables in one call: `--table` repeated, or `--tables` glob patterns of the database's
  `schema.table` names (e.g. `sales.*`, all tables of a schema) with `--exclude`. One configuration with a bundle per
  table, each with its own date filter or none; a table that can't be profiled is left out and named in the header.
  A repeated `--table` kept only the last. `Backend.tables()` lists a database's tables (`DuckDBBackend`: DuckDB's
  catalog) ([#632](https://github.com/ottogroup/koality/issues/632))
- `koality init --tables` lists the tables of BigQuery (of the datasets the patterns name, `sales.*` or
  `my-project.sales.*`), Snowflake and Redshift (both untested against a real account) in the source's own catalog
  ([#761](https://github.com/ottogroup/koality/issues/761))

### Changed

- Plain `koality validate` (without `--connect`), which doesn't run `database_setup`, warns about a variable of
  `database_setup` that `-dsv` or `DATABASE_SETUP_VARIABLES` doesn't give, instead of exiting 2, so the GitHub Actions
  recipe's pull-request job validates a configuration whose run takes a password from the secrets; with `--connect`
  it's still an error ([#884](https://github.com/ottogroup/koality/issues/884))
- With `aggregate_at_source`, computing the aggregates of an identifier filter's values in a query each (e.g. as rows
  match several values) is a warning naming the number of queries and why, not an INFO line
  ([#896](https://github.com/ottogroup/koality/issues/896))
- The progress bar of the checks is shown only if stderr is a terminal, not in CI or scheduler logs or a captured
  stderr; `--progress` or `progress=True` shows it anyway ([#692](https://github.com/ottogroup/koality/issues/692))
- `Config.from_yaml` raises koality's exceptions, each also the type it raised before: `ConfigSyntaxError` for text that
  isn't YAML, `ConfigValidationError` for a configuration that doesn't validate and `ConfigError` for a value that can't
  be read or an `include` that fails (also from `include_bundles`), each also a `ValueError`; `CheckExecutor` raises a
  `DatabaseSetupError` for a `database_setup` that fails, so `except KoalityError` catches each
  ([#693](https://github.com/ottogroup/koality/issues/693))
- koality's own DuckDB connection runs in UTC (`SET TimeZone = 'UTC'`): a date filter on a TIMESTAMPTZ column selects
  its rows of the UTC day, not of the machine's time zone's day, as koality's dates (e.g. `today`) are UTC, and so
  do your own SQL's time functions (`current_date`, `date_trunc('day', …)` of a TIMESTAMPTZ) in a `CustomSqlCheck` or
  `database_setup`. Set another time zone in `database_setup` to keep the old behaviour; a connection passed to
  `CheckExecutor` keeps its own time zone ([#422](https://github.com/ottogroup/koality/issues/422))
- **BREAKING:** `IqrOutlierCheck`'s `iqr_factor` is at most 3, Tukey's far-out factor; a larger one, which flags
  hardly any row, is a configuration error (a factor of 1e16 or more gave a metric name that was invalid SQL)
  ([#444](https://github.com/ottogroup/koality/issues/444))
- The aggregates computed with `aggregate_at_source` are written with `CASE` instead of `IF` and `COUNTIF`, which
  Snowflake lacks, and their shares, averages and standard deviations of floats (`1e0`), which Snowflake doesn't
  round to 6 decimals as it does integers'; their values are unchanged
  ([#448](https://github.com/ottogroup/koality/issues/448))
- **BREAKING:** Two checks measuring different values as the same metric of the same table, column and identifier
  are rejected when their results have the same `DATE`, not only the same date filter value: a check without a date
  filter (or without a date filter's value) next to one with `value: today` is rejected, as both write the run's day,
  and so is one next to a fixed date (e.g. `value: 2024-01-10`) on that day only; give one a `metric_name`
  ([#463](https://github.com/ottogroup/koality/issues/463))
- Every workflow installs the uv pinned in the checked-out `pyproject.toml` (the `ci` dependency group's `uv==…`,
  which `astral-sh/setup-uv` reads and Dependabot bumps) instead of the newest uv, so the release's `publish` job,
  which can run days after its `build` job, uses the same uv; a pull request changing only a workflow runs the tests,
  which check the workflows ([#519](https://github.com/ottogroup/koality/issues/519))
- `NullRatioCheck` and `MatchRateCheck` compare their unrounded ratio with the thresholds, as the other ratio checks
  do, and store it unrounded in `result_table` (e.g. `0.0004`, not `0.0`): rounded to 3 decimals, a strict threshold
  (`upper_threshold: 0`, `lower_threshold: 1`) passed with up to 0.05% offending rows
  ([#544](https://github.com/ottogroup/koality/issues/544))
- `RelCountChangeCheck` compares its unrounded change with the thresholds and stores it unrounded (e.g. `0.0004`, not
  `0.0`), computed from the counts' sum without floating-point error; `RelChangeCheck` rounds to 9 decimals, which
  leaves out floating-point error: rounded to 3 decimals, `lower_threshold: 0` or `upper_threshold: 0` passed a change
  of up to ±0.0005 ([#584](https://github.com/ottogroup/koality/issues/584))
- With `aggregate_at_source`, a `ValueSetCheck` (and `ValuesInSetCheck`, `RollingValuesInSetCheck`) whose `value_set`
  has a number or boolean is computed at a source DuckDB reads (e.g. a DuckDB file, Postgres or MySQL) again, its
  text comparison with a text column included; its rows are fetched where the source's SQL can't tell a text column
  by its type (e.g. BigQuery, Snowflake, Redshift) or compares text by a collation (SQL Server), and in Athena, where
  it's untested
  ([#585](https://github.com/ottogroup/koality/issues/585))
- A `ValueSetCheck` (and `ValuesInSetCheck`, `RollingValuesInSetCheck`) whose `value_set` has a number or boolean
  (e.g. `[1, 2]`) compares it as text with a text or ENUM column, as a set mixing text and numbers: DuckDB cast the
  column to the numbers' type, counting `'01'` as `1` and erroring on text that isn't a number instead of failing. A
  boolean is the text `'true'` or `'false'` then (not `'True'` or `'t'`). Such a set is computed in DuckDB, not at
  the source with `aggregate_at_source`
  ([#546](https://github.com/ottogroup/koality/issues/546))
- `database_setup`, `database_accessor` and `defaults` are optional: left out or empty (e.g. `database_accessor:`),
  they're `""`, `""` and `{}`, as configs wrote them out for tables in DuckDB itself; a bundle's empty `defaults:` is
  none too
  ([#550](https://github.com/ottogroup/koality/issues/550))
- An alert lists missing data (or a missing table) once per table and date, with its identifiers and number of
  checks, as the log does, before the other checks' lines: a late table's checks no longer fill its 20 lines
  ([#564](https://github.com/ottogroup/koality/issues/564))
- An error raised while a check is created (e.g. a `RelCountChangeCheck` without a date filter) names its bundle and
  index, as the config's validation errors do: `Bundle 'orders', check 1 (RelCountChangeCheck): ...`
  ([#604](https://github.com/ottogroup/koality/issues/604))
- **BREAKING:** Result identifiers change for two kinds of checks, so their history in `result_table` (of
  `adaptive_thresholds`) starts anew: an identifier filter with another operator than `=` names its results with it,
  `shop!=DE`, `shop>=3`, `shop IN (AT, DE)` (a list sorted, without duplicates), `shop LIKE D%` (`!=DE`, `IN (AT, DE)`
  and so on with `filter_name` or `column_name` as `identifier_format`), no longer as `=` (`shop=DE`, a list as
  `shop=['DE', 'AT']`), the results of `shop = 'DE'`; and a two-table check is named after the table whose identifier
  filter selects rows, no longer after a left table's filter that only names the results (`ALL`), and after both tables'
  (`shop_l=DE vs shop_r=AT`) when both select other rows ([#608](https://github.com/ottogroup/koality/issues/608),
  [#610](https://github.com/ottogroup/koality/issues/610))
- The checks' alert goes out after the run wrote its results and `log_path`, no longer before: a SIGTERM or SIGINT
  while a webhook answers slowly lost the finished run (no rows in `result_table`, no report, an earlier run's
  `log_path`). If writing the results fails, the checks' alert still goes out, then the error's; if it's interrupted,
  none, as from any interrupted run (before, the checks' alert had gone out). The webhook's JSON report of the checks'
  alert now has the run's `insert_timestamp` ([#647](https://github.com/ottogroup/koality/issues/647))
- A misspelled `check_type` (also of the defaults), option or key names the closest valid one (`Did you mean
  'NullRatioCheck'?`, also for `null_ratio`) and the check by its bundle and index, and links the check types' docs
  instead of listing all 30;
  `-o` with a name that's neither a filter of the defaults nor a setting is a usage error naming the filters and the
  closest name (or the bundle whose filter it is), not the defaults' `Unknown key(s)`
  ([#654](https://github.com/ottogroup/koality/issues/654))
- An error that stops the run (e.g. a misspelled column of a table fetched with a `database_accessor`) logs its
  traceback at debug level only (`koality run -v`), not before the `Error:` line, which says it
  ([#655](https://github.com/ottogroup/koality/issues/655))
- A `database_accessor` (or `left_accessor`, `right_accessor`, `result_accessor`) that isn't attached names the
  attached databases, and a missing table without a `database_accessor` (and without a database in its name) names
  them too, when `database_setup` attached any ([#659](https://github.com/ottogroup/koality/issues/659))
- A YAML syntax error is located in the configuration's file (or the included file it is in), not in
  `<unicode string>`, and `koality run` names the configuration as the other commands do; an unquoted `*` (e.g.
  `check_column: *`) gets a hint that YAML reads it as an alias
  ([#661](https://github.com/ottogroup/koality/issues/661))
- A relative path in `database_setup` (e.g. `ATTACH 'shop.duckdb'`) is relative to the directory koality runs in, not
  to the configuration's file: the docs say so and advise `(READ_ONLY)` for a database only read, and an `ATTACH`
  that created a new, empty database at a relative path (also one with `sqlite:` or `ducklake:`) is warned of, naming
  the directory ([#656](https://github.com/ottogroup/koality/issues/656))
- README: 29 check types, and `koality extensions list` among the commands; a unit test compares both with the code
  ([#660](https://github.com/ottogroup/koality/issues/660))
- **BREAKING:** `CheckExecutor` takes only its documented arguments: an unknown keyword raises a `TypeError` instead
  of being accepted and ignored since 0.x (e.g. a misspelled `send_alert=False`, which sent the alerts), and its
  unused `kwargs` attribute is gone ([#695](https://github.com/ottogroup/koality/issues/695))
- `adaptive_thresholds` reads the history of its checks only: `Backend.read_results` takes their (metric, table,
  column, identifier) as `result_keys` and the built-in backends filter `TABLE`, `COLUMN` and the identifier column by
  them in SQL, so a run no longer reads the rows of every table and identifier with the same metric (e.g. all shops'
  `row_count` for one shop's run: 30 rows instead of 600,000 with 20,000 shops in the history). A third party's
  `read_results` without `result_keys` is called as before ([#671](https://github.com/ottogroup/koality/issues/671))
- `keys_table`: a run's keys are made as the backend writes them (`write_keys` gets a `Sequence`, no longer a list of
  them all), and DuckDB binds at most `DuckDBBackend.INSERT_BATCH_SIZE` (10,000) rows per statement; more are bound
  batch by batch into a TEMP table and appended from it in one INSERT, so a failing row still persists nothing. 1
  million keys took 1.5 GB of memory to write, now 0.24 GB ([#694](https://github.com/ottogroup/koality/issues/694))
- `koality validate --connect` binds the queries a run sends instead of looking names up, so that it fails where the run
  would: at the source each table's fetch query, each query of aggregates computed at the source, each source query and
  each query of a side in another database (`Backend.bind`: DuckDB binds a `LIMIT 0` of it, which reads no rows;
  BigQuery's dry run; Snowflake's and Redshift's `EXPLAIN`), then each check's own queries in DuckDB on empty tables of
  the columns and types those return (`DataQualityCheck.query_error`). So a type error or a function DuckDB lacks is
  reported too, and no column the run binds is reported missing: an expression filter column computed at the source with
  `aggregate_at_source` ([#650](https://github.com/ottogroup/koality/issues/650)), a schema-qualified column on a side
  in another database or a schema's macro ([#668](https://github.com/ottogroup/koality/issues/668)). Each problem is the
  run's error for the check (`Failed to load data for table orders: Binder Error: ...`), masked as the run's; the
  message starts `Configuration '...' would fail when run:`, and a valid one ends `its queries bind on its database.`
  Names are still looked up where a source's backend can't bind a query (`Backend.bind` raises `NotImplementedError`),
  and for what only the diagnostics read. Where a source can't tell a query's columns without running it (BigQuery,
  Snowflake, Redshift), the checks' own queries on its data aren't bound. An error a query raises only on rows (e.g. a
  filter value that can't be cast) still shows in the run only ([#650](https://github.com/ottogroup/koality/issues/650))
- `koality explain --connect` plans Snowflake's and Redshift's queries with their `EXPLAIN` (`Backend.plan`)
  ([#650](https://github.com/ottogroup/koality/issues/650))
- A table's fetch reads a column only of the days that read it: where checks of other days (e.g. a rolling window's,
  `rolling_days`, `interval_days`, `reference_days`) read other columns than the day's checks, each set of days is a
  part of the fetch (`executor.fetch_parts`), a query and a staged table of its own, which its checks read. One
  `RelCountChangeCheck` with `rolling_days: 30` next to 30 `NullRatioCheck`s of one day fetched the 30 columns for 31
  days (2.2 GB of memory for 10 million rows); now one query fetches them of the day and another the date column of
  the 31 days (0.17 GB). Days are fetched apart only where that reads fewer days times columns; a table whose checks
  read the same days, all columns (`*`), days that aren't a range (e.g. `>=`) or with a `CustomSqlCheck` keeps its one
  query. A source that can't skip rows by their date (e.g. a CSV file) is scanned once per part:
  `fetch_in_parts: false` (in the `defaults`, a bundle's defaults or on a check of the table) keeps a table's one fetch.
  `koality explain` shows each part ([#669](https://github.com/ottogroup/koality/issues/669))
- A key that only a check sets (e.g. a `ValueSetCheck`'s `direction`, `metric_name`) in the `defaults` is still an
  unknown key, now said to be an argument of those check types that isn't taken from the defaults
  ([#744](https://github.com/ottogroup/koality/issues/744))
- A `ValueSetCheck` (and `ValuesInSetCheck`, `RollingValuesInSetCheck`) whose `value_set` has a number or boolean
  (e.g. `[1, 2]`) compares it as text with a text or ENUM column, as a set mixing text and numbers: DuckDB cast the
  column to the numbers' type, counting `'01'` as `1` and erroring on text that isn't a number instead of failing. A
  boolean is the text `'true'` or `'false'` then (not `'True'` or `'t'`). With `aggregate_at_source`, such a set is
  computed in DuckDB where the source's SQL can't tell a text column by its type (see the entry of
  [#585](https://github.com/ottogroup/koality/issues/585))
  ([#546](https://github.com/ottogroup/koality/issues/546))
- `koality validate --connect` binds the queries a run sends instead of looking names up, so that it fails where the run
  would: at the source each table's fetch query, each query of aggregates computed at the source, each source query and
  each query of a side in another database (`Backend.bind`: DuckDB binds a `LIMIT 0` of it, which reads no rows;
  BigQuery's dry run; Snowflake's and Redshift's `EXPLAIN`), then each check's own queries in DuckDB on empty tables of
  the columns and types those return (`DataQualityCheck.query_error`). So a type error or a function DuckDB lacks is
  reported too, and no column the run binds is reported missing: an expression filter column computed at the source with
  `aggregate_at_source` ([#650](https://github.com/ottogroup/koality/issues/650)), a schema-qualified column on a side
  in another database or a schema's macro ([#668](https://github.com/ottogroup/koality/issues/668)). Each problem is the
  run's error for the check (`Failed to load data for table orders: Binder Error: ...`), masked as the run's; the
  message starts `Configuration '...' would fail when run:`, and a valid one ends `its queries bind on its database.`
  Names are still looked up where a source's backend can't bind a query (`Backend.bind` raises `NotImplementedError`),
  for what only the diagnostics read, and, without a `database_accessor`, a filter column's expression (the lookups of
  [#599](https://github.com/ottogroup/koality/issues/599) and [#616](https://github.com/ottogroup/koality/issues/616)),
  whose problem the bind may report too, so it can be listed twice for a check. Where a source can't tell a query's
  columns without running it (BigQuery, Snowflake, Redshift), the checks' own queries on its data aren't bound. An error
  a query raises only on rows (e.g. a filter value that can't be cast) still shows in the run only
  ([#650](https://github.com/ottogroup/koality/issues/650))
- **BREAKING:** A check that takes a text column's largest or smallest value as a number is an `ERROR`, as text isn't in
  the order of the numbers it holds: a `MaxCheck` found `'9'`, not `'100'`, so `upper_threshold: 50` passed. The error
  names the column's type and the fix, `cast: DOUBLE` on the check (an ENUM's and a JSON column's too; a BLOB, e.g. of a
  SQLite column without a type, is an error as well). It applies to `MaxCheck`, `MinCheck` (also with
  `aggregate_at_source`), `RelChangeCheck` with `aggregate: min` or `max` and `ReconciliationCheck` with a `MIN` or
  `MAX` of text in its aggregate, read or cast to a number (there the fix is `MAX(CAST(x AS DOUBLE))`), and
  `koality validate --connect` reports it. A `DriftCheck` with `method: ks` is an `ERROR` only if the column's text puts
  numbers in another order, which only a run finds. Nothing is cast implicitly
  ([#837](https://github.com/ottogroup/koality/issues/837))
- **BREAKING:** So is one that takes the largest or smallest value of a `UNION` or `BIT` column: DuckDB orders a `UNION`
  by its members, so the largest of 100 and the text `'9'` was 9, and a `BIT` was read by its digits, `'100'` as 100,
  not 4. Check a member (`check_column: amount.num`), or a `BIT` with `cast: HUGEINT`. A filter by `<`, `<=`, `>` or
  `>=` and a `RangeRatioCheck` of a `UNION` are an `ERROR` too ([#864](https://github.com/ottogroup/koality/issues/864))
- **BREAKING:** A `StringLengthCheck` of a column that isn't text is an `ERROR` that names its type: a `LIST`'s was its
  number of elements, a `BIT`'s that of its bits. Set `cast: VARCHAR` for the length of its text; for a list's elements,
  use a `CustomSqlCheck` with `MAX(len({column:tags}))`. With `aggregate_at_source`, BigQuery's and Snowflake's own
  `LENGTH` still decides ([#868](https://github.com/ottogroup/koality/issues/868))
- **BREAKING:** A `FreshnessCheck` with only an `upper_threshold` and `reference: now` (or no date filter) is an `ERROR`
  if the column's latest value is more than a day in the future: its negative age is below any `upper_threshold`, so one
  row of `2099-01-01` passed a table whose loads had stopped. If the column may be in the future, e.g. a planned date,
  set a `lower_threshold` (or a negative `upper_threshold`), which then judges the age as before; else leave such rows
  out with a filter. Up to a day ahead, e.g. of a clock that is off, the age is compared as before
  ([#865](https://github.com/ottogroup/koality/issues/865))
- A `DriftCheck` with `bins` gives values below the reference days' smallest a bin of their own if one repeated value
  alone fills the lowest bin (at least `1 / bins` of the reference days' values): they were in its bin, so a constant
  column that dropped had a PSI of 0. Where the checked day has such values, its PSI rises, e.g. by 0.05 for 1% of them
  and by 18.4 for 100%, and so does the history of `adaptive_thresholds`; without any, or where no value fills the
  lowest bin (e.g. of most prices), it's as before ([#863](https://github.com/ottogroup/koality/issues/863))
- A `DriftCheck` with `bins` gives all values below a repeated value that alone fills the lowest bin a bin of their
  own, not only those below the reference days' smallest, as the values above a frequent largest edge have: a day of
  only the rare values below a frequent one had a PSI of 0 or almost, now about 11. It changes the PSI of such columns
  within their range, and so the history of `adaptive_thresholds`: a day missing all values below the frequent one
  now drifts, by about 0.31 if they're 5% of the reference days' values (0.11 for 2%), which a small day may miss by
  chance; and with `bins: 2`, a frequent value in the middle is a bin of its own, so a day on which it's spread out
  drifts (4.9 instead of 0.08 for half the values 10 and the others from 0 to 20, each shifted by up to 5). Values
  below the reference days' smallest drift less where values below the frequent one were in the reference days, as
  their bin isn't empty there (6.7 instead of 17.9 in one case)
  ([#872](https://github.com/ottogroup/koality/issues/872))
- **BREAKING:** An `IqrOutlierCheck` or `DriftCheck` of a day whose rows are all NULL in its column fails with its own
  metric and the value NULL, as an `AverageCheck` of the column does, not as `data_exists` ("No data in ..."): the day
  has rows, so `missing_data: pass` or `warn` no longer lets a column that went entirely NULL pass. An
  `IqrOutlierCheck` without `min_history` values the days before is then an `ERROR`, as on a day with values. As
  the NULL value of any check, it's recorded as `MONITOR_ONLY` with `monitor_only: true` and a `WARN` with `severity:
  warning`, where missing data failed them: set `monitor_only` back once the check has settled, or add a
  `NullRatioCheck` of the column. A query or dashboard of `result_table` that looks for `data_exists` rows of these
  checks finds such a day under the check's `METRIC_NAME` with a NULL `VALUE`
  ([#886](https://github.com/ottogroup/koality/issues/886))

### Deprecated

- `ValuesInSetCheck`, removed in koality 3.0: use `ValueSetCheck` with `direction: values_in_set`, whose metric name
  is the same, so a check's history in `result_table` (e.g. of its `adaptive_thresholds`) carries over. `koality
  validate` shows, `koality run` logs a warning per check of a deprecated type (`Config.deprecations()`)
  ([#452](https://github.com/ottogroup/koality/issues/452), [#867](https://github.com/ottogroup/koality/issues/867))

### Removed

- `CustomSqlCheck.TRAILING_SEMICOLONS`, a regular expression that also cut at a semicolon in a string literal:
  `koality.checks.strip_trailing_semicolons(sql)` strips the trailing ones
  ([#426](https://github.com/ottogroup/koality/issues/426))

### Fixed

- A list in a filter or a check's column on BigQuery or Snowflake (`country IN UNNEST(['DE', 'AT'])`) was taken for
  an array's element by an index, whose first is the 0th there, so its filter was applied in DuckDB only and its check
  computed on fetched rows; DuckDB's parse now tells a subscript (`items[1]`) from a list
  ([#930](https://github.com/ottogroup/koality/issues/930))
- `poe type` passes with ty 1.x as with the locked 0.0.x, so the dev dependency can go up: the alert's HTTP handlers
  make their connections with a method of `do_open`'s signature, and `RangeRatioCheck`'s timestamp bounds are compared
  as instants of one kind; nothing else changes ([#889](https://github.com/ottogroup/koality/issues/889))

- With `aggregate_at_source`, a check of an expression the source computes otherwise than DuckDB is computed in DuckDB
  on its fetched rows, as a filter on one is applied there: an array's element (`items[1]`, the second in BigQuery
  and Snowflake; by any index, `items[n]` too, but BigQuery's `OFFSET()` and `ORDINAL()`), a division in Snowflake
  (to 6 decimals), `%` and `^` (an exclusive or) in BigQuery, and in BigQuery a column in double quotes (a text there,
  so a `NullRatioCheck` of `"first" || "last"` was always 0). Reading their rows costs more than an aggregate; a filter
  with `^` or an index other than a number is applied in DuckDB only too
  ([#883](https://github.com/ottogroup/koality/issues/883), [#876](https://github.com/ottogroup/koality/issues/876))
- `aggregate_at_source` sends about as few statements as 1.1.0 again: the types of a table's columns come from one
  `DESCRIBE` of it per run, also for all days of `--from/--to`, not a look-up per check and column at the source and
  per check of a table whose rows weren't staged; a check of staged rows looks up its columns' types once per table,
  not before each of its queries, and a table's reference once per run. E.g. 400 checks of a 400-column SQLite table
  send 409 statements instead of 1,475 ([#892](https://github.com/ottogroup/koality/issues/892),
  [#896](https://github.com/ottogroup/koality/issues/896))
- After one check's SQL error fails its table's fetch (e.g. a misspelled column), the checks of the same fetch are
  bound once and those of others halved until the failing ones are found: a few `EXPLAIN`s or dry runs at the source,
  not one per check and identifier value; if all fail (e.g. by a misspelled filter of all), one per fetch
  ([#895](https://github.com/ottogroup/koality/issues/895))
- Without a `database_accessor`, the checks of a table in an attached MySQL, MariaDB or SQL Server read its rows staged
  in DuckDB, one query per table, as with an accessor (but a count of rows). The extensions sent a check's whole query
  to the database, which computed it by its collation and coercions (`'ab1'` and `'AB1'` one value for a
  `DuplicateCheck`, a distinct `CountCheck` or an `each` with `value: "*"`, whose value's result went missing; at
  MySQL, text averaged as numbers), and SQL Server's ignored a `RelChangeCheck`'s filters but its date and text
  filters, giving each identifier the value of all rows. A text column of a binary collation (e.g. `utf8mb4_bin`,
  MariaDB's `JSON`), which MySQL's result of the staging query gives as a `BLOB`, is staged as text, and a
  `FreshnessCheck`'s or `DateGapCheck`'s rows, of every day up to its, apart with their own columns
  ([#891](https://github.com/ottogroup/koality/issues/891), [#901](https://github.com/ottogroup/koality/issues/901),
  [#917](https://github.com/ottogroup/koality/issues/917), [#919](https://github.com/ottogroup/koality/issues/919))
- A filter with a boolean value (`value: true`) on a MySQL or MariaDB table is applied in DuckDB: without a
  `database_accessor`, MySQL compared it as a number in the queries sent to it whole, so a text `'true'` wasn't true
  and the checks read other rows ([#918](https://github.com/ottogroup/koality/issues/918))
- Runs that create the same `result_table` or `keys_table` in SQL Server at once all keep their results: the
  extension's cached catalog didn't know the table another run created, so all runs but the first failed to persist
  ([#900](https://github.com/ottogroup/koality/issues/900))
- A filter on a column of a type of the source's own that DuckDB reads as text or a boolean is applied in DuckDB, to
  the value DuckDB reads: Postgres's `json`, `inet`, `money`, … (it compared the value as the type, or stopped the
  run with `operator does not exist: json = unknown`), MySQL's `JSON`, `TIME`, `TINYINT(1)` and `BIT` (no text
  equalled a JSON value, `'100:00:00'` was after `'10:00:00'`, a stored 2 wasn't `true`; without an accessor, a row
  count's filter on a `BIT` was MySQL's) and SQL Server's `text`, `ntext`, `xml` and `sql_variant` (it stopped the
  run). Without a `database_accessor`, a `MatchRateCheck` or `RowDiffCheck` joining on such a Postgres column reads
  its rows staged in DuckDB, instead of failing with `operator does not exist: inet = text`
  ([#885](https://github.com/ottogroup/koality/issues/885), [#898](https://github.com/ottogroup/koality/issues/898),
  [#902](https://github.com/ottogroup/koality/issues/902), [#911](https://github.com/ottogroup/koality/issues/911))
- Checks of an identifier filter's `each` with a list of about 1,000 values or more: with `aggregate_at_source` their
  aggregates are one query again, not a query per value, which DuckDB's parser refused as nested too deeply
  ([#893](https://github.com/ottogroup/koality/issues/893)); a SQLite source takes their fetch, whose filter of a group
  per value it refused from 999 values, which stopped the run ([#894](https://github.com/ottogroup/koality/issues/894)).
  The text and integer values of one identifier filter are now written as `IN` lists of up to 1,000 values of one
  type, where each value's filter is that its column equals it
- The JSON report, a webhook's alert and a JUnit report list a value of the data in a check's diagnostics (`rows`,
  `keys`) of more than 1,000 characters as its first 999 and `…`, as a message cuts it to 40: two failed checks of
  values of 1 MB made a webhook's body of 20 MB, which receivers refuse
  ([#896](https://github.com/ottogroup/koality/issues/896))
- Upgrading from 1.x: the `adaptive_thresholds` of a `NullRatioCheck`, `MatchRateCheck`, `RelCountChangeCheck`,
  `FreshnessCheck` or `DriftCheck` don't fail unchanged data because 1.x wrote these checks' values rounded into
  `result_table` (e.g. a NULL ratio of 0.0002 as `0.0`, which made both thresholds 0). While a check's window (28 days
  by default) has a value of 1.x, its thresholds from history are wider by that rounding: by 0.0005, a `DriftCheck`'s
  by 0.00005. After that they're those of the unrounded values alone. Nothing to do, but fixed thresholds aren't
  widened. To tell the rows apart, an `INSERT_TIMESTAMP` is now in whole milliseconds, 1.x's has microseconds: a
  `result_table` whose column doesn't keep them (one you created or copied; koality creates it with them) gets no
  wider thresholds ([#862](https://github.com/ottogroup/koality/issues/862)), e.g. a MySQL `DATETIME` without
  fractions: `ALTER TABLE ... MODIFY INSERT_TIMESTAMP datetime(6)` while 1.x still writes. In MySQL, 1.x couldn't
  write a result with an open threshold, so such checks start without history
  ([#905](https://github.com/ottogroup/koality/issues/905))
- A `DOUBLE` or `FLOAT` column isn't equal to an integer it can't hold, which DuckDB rounds to it: the filter `id =
  9007199254740993` selected the row with 9007199254740992, and a `MatchRateCheck` or `RowDiffCheck` of a `BIGINT` or
  `DECIMAL` ID or amount migrated to a `DOUBLE` (or an `INTEGER` to a `FLOAT`, from 16777217) found the two equal. A
  number as DuckDB writes the column's value, e.g. 0.1, still equals it
  ([#861](https://github.com/ottogroup/koality/issues/861))
- A quoted number beyond the type of the integer or `DECIMAL` column it's compared with, e.g. `"3000000000"` with an
  `INTEGER`, equals none of its values and is above (or below) all, as an unquoted one, not a Conversion Error
  ([#861](https://github.com/ottogroup/koality/issues/861))
- A `TIME` column compared with a day alone (`"2024-01-01"`) is an `ERROR`, as with a timestamp: DuckDB read the day as
  `00:00:00` ([#868](https://github.com/ottogroup/koality/issues/868))
- `format: url` of a `RegexMatchCheck` doesn't match a host that ends in a number but isn't an IPv4 address, e.g.
  `http://999.1.1.1` ([#868](https://github.com/ottogroup/koality/issues/868))
- A `FreshnessCheck` of a `TIME` or `INTERVAL` column, which has no day, is an `ERROR`, not the hours since 1970
  ([#868](https://github.com/ottogroup/koality/issues/868))
- An identifier's control characters (a value of the data with an identifier filter's `each` and `value: "*"`) are
  escaped in the checks' messages, so in the log, `log_path` and alerts, and in the JUnit and Markdown reports: one
  with a line break or a terminal's escape sequence could add a line of its own. `result_table` and the JSON report
  keep the value ([#870](https://github.com/ottogroup/koality/issues/870))
- An alert's line for a recovered check names its identifier, metric and date, as a failure's does, e.g. `shop=A: Metric
  row_count passes again on 2024-01-10 (last result: FAIL)`; without the identifier with `include_values: false`
  ([#870](https://github.com/ottogroup/koality/issues/870))
- A `MatchRateCheck`'s `check_column`, which only names the result, isn't fetched with a `database_accessor` any more:
  one that isn't a column of the left table was an `ERROR` there, but not without a `database_accessor`
  ([#870](https://github.com/ottogroup/koality/issues/870))
- A column that's an expression with an operator (a check's, a filter's, a key or join column, `{column:...}`) is
  written in parentheses, so a check reads it as one value next to its own operators. `NOT (id > 3)` or `a OR b` gave a
  `NullRatioCheck`, `DuplicateCheck`, `DistinctRatioCheck`, `DriftCheck` or `ValueSetCheck`, and `id - 5` in a
  placeholder (`{column:id - 5} * 2`), a wrong value without an error. A comparison works as a filter's column too
  (`column: amount > 0`, `value: true`), applied in DuckDB only where the source may compare otherwise: NaN in
  BigQuery, text by a collation in Redshift, Snowflake, MySQL or Postgres. The SQL of other columns stays as it was
  ([#871](https://github.com/ottogroup/koality/issues/871))
- A filter's column with `IS [NOT] DISTINCT FROM`, or a comparison with the operator `IN` or `NOT IN`
  (`column: amount > 0`, `value: [false]`, `operator: IN`), is compared as a whole: it selected other rows without an
  error, as `amount > (0 IN (FALSE))` ([#915](https://github.com/ottogroup/koality/issues/915))
- A check of an expression (`check_column: upper(code)`) without a `metric_name` is named by its words
  (`upper_code_null_ratio`): it was a parser error (one ending in a name, e.g. `items[1].x`, keeps that name). A
  column with a `--` comment, which hid the rest of the check's query (an `ERROR`, or a `KeyError` traceback), is a
  validation error. `koality print` (without `--show-secrets`) and `koality explain` (without `--connect`) warn of a
  `-dsv` variable that isn't given, as `validate` does, instead of exiting with 2. `include: ["**/*.yaml"]` warns of a
  symlink out of the configuration's directory that it leaves out, as `include: ["**"]` does
  ([#916](https://github.com/ottogroup/koality/issues/916))
- A `FreshnessCheck` of a `TIMESTAMPTZ_NS` column (DuckDB 2's timestamp with a time zone and nanoseconds, e.g. an Arrow
  one's, so likely Snowflake's `TIMESTAMP_LTZ` and `TIMESTAMP_TZ`) isn't an error any more, and it, a `LagCheck`, the
  diagnostics, `each` with `value: "*"` and a `result_table`'s `INSERT_TIMESTAMP` treat one as a `TIMESTAMPTZ`
  ([#828](https://github.com/ottogroup/koality/issues/828))
- An executor can run after `koality.explain.explain` was called with it: the call left its connection with an
  unfinished result, so the next query on it failed ([#844](https://github.com/ottogroup/koality/issues/844))
- Snowflake: a `FreshnessCheck` with `cast: TIMESTAMPTZ` reads text without an offset in the DuckDB session's time
  zone (UTC by default), not in Snowflake's session's `TIMEZONE`, and cuts text with one at the UTC day's end, not at
  its offset's, as in DuckDB ([#830](https://github.com/ottogroup/koality/issues/830))
- Snowflake (not tested against it): the date filter takes the day of a `TIMESTAMP_LTZ` or `TIMESTAMP_TZ` column in the
  DuckDB session's time zone (UTC by default), as DuckDB does, not in Snowflake's session's `TIMEZONE` or the value's
  offset, so a check gets all its day's rows, the same with `aggregate_at_source`; koality looks up a table's column
  types once per run. An expression of such a
  column as the date filter's column, and a table whose types can't be looked up, are warned about
  ([#574](https://github.com/ottogroup/koality/issues/574))
- Snowflake: with `aggregate_at_source`, a `RegexMatchCheck` of a column that isn't text (or of an expression) is
  computed on fetched rows, so it's the error it is without, not the share of matches of the text Snowflake makes of
  e.g. a date ([#615](https://github.com/ottogroup/koality/issues/615))
- Redshift: a table's columns are looked up in `SVV_ALL_COLUMNS` by its names as Redshift stores them, not with
  `LOWER()` in the filters, which AWS advises against; ignoring case only if that finds none. A quoted name with
  upper-case letters is looked up as written first, then in lower case
  ([#817](https://github.com/ottogroup/koality/issues/817))
- BigQuery: the columns of a table of a domain-scoped project, written `` `example.com:shop`.sales.orders ``, are looked
  up in its dataset, not in one that doesn't exist ([#820](https://github.com/ottogroup/koality/issues/820))
- Checks of a ClickHouse table gave wrong values without an error: a `NullRatioCheck` 0 whatever the NULLs, without a
  `database_accessor` (e.g. `table: ch.events.orders`) or with `aggregate_at_source`, and without a `database_accessor`
  also a `ConditionCheck`, `CustomSqlCheck` or `ReconciliationCheck` with an `IS NULL` or `IS NOT NULL`. A
  `ValueSetCheck` with `values_in_set` crashed the connection there. DuckDB evaluates such expressions wrongly on the
  rows of the `clickhouse_scanner` extension for DuckDB 2.0: koality now stages the rows first, or computes the value
  without them. A `value_set` with a number is now computed there too with `aggregate_at_source`
  ([#580](https://github.com/ottogroup/koality/issues/580))
- Without a `database_accessor`, a `CustomSqlCheck` without `{where}` read only some rows of a table whose source
  applies the check's filter otherwise (e.g. MySQL a value with a backslash), not all
  ([#580](https://github.com/ottogroup/koality/issues/580))
- The MySQL page warns that `CREATE TABLE IF NOT EXISTS` in `database_setup` empties an existing MySQL or MariaDB table
  (a bug of DuckDB 2.0.1's `mysql` extension; koality's own tables aren't affected), and the MySQL and Postgres pages
  link the extensions' issues koality works around ([#812](https://github.com/ottogroup/koality/issues/812))
- Under `SET integer_division = true` (e.g. in `database_setup`), koality's SQL still divides as DOUBLEs:
  `NullRatioCheck`'s, `MatchRateCheck`'s and `RowDiffCheck`'s shares and `DriftCheck`'s PSI shares (also in its
  diagnostics) were integer divisions, 0 or 1, so e.g. any drift's PSI was about 0
  ([#675](https://github.com/ottogroup/koality/issues/675))
- `DriftCheck` with `bins`: an edge's position among the reference days' values is computed in integers, so an edge
  at a whole position is the value there and a number's other edges are interpolated exactly, not QUANTILE_CONT's
  floating-point result just below them (0.7 of 0 to 90 was 62.99999999999999, of 0 to 45 31.499999999999996), which
  put a value equal to the edge in the bin above ([#703](https://github.com/ottogroup/koality/issues/703))
- `ReconciliationCheck`: of an aggregate that is one `SUM(x)` or `AVG(x)` of DOUBLEs, a difference within the rounding
  error the sums can carry is 0: each side's (n - 1) · 2^-53 of its `SUM(ABS(x))` of its n summed values, at most 1e-12
  of it, computed with it (at its source too). So the same DOUBLEs netting to about 0 in another order reconcile, not
  -50% or NULL ([#676](https://github.com/ottogroup/koality/issues/676))
- An errored two-table check whose side in another database couldn't be read (or a source query check whose result
  couldn't be fetched) has no `query` in its diagnostics, which showed the connection's own table in place of the
  side's ([#723](https://github.com/ottogroup/koality/issues/723))
- With a `database_accessor`, an error of one check's SQL (e.g. a misspelled filter column) in its table's fetch is
  that check's `ERROR`, not the run's: each check's fetch is bound, and the others' rows fetched without it; at
  BigQuery, Snowflake or Redshift the run still stops if every check of the table fails, or the error's type doesn't
  tell an SQL error (e.g. Snowflake's) ([#766](https://github.com/ottogroup/koality/issues/766))
- A source query (`FreshnessCheck`, `DateGapCheck`), a side in another database, a `SchemaCheck`'s column types and a
  copy staged without an accessor take the rule of the data-exists query: an error of the SQL or the data is the
  checks', a lost connection or another error stops the run; at BigQuery, Snowflake or Redshift, whose errors don't
  tell, any error of a check's query but a missing table is the checks'
  ([#767](https://github.com/ottogroup/koality/issues/767))
- `koality explain` lists the copy a run without a `database_accessor` stages for a filter its source applies
  otherwise, and the checks reading it; unconnected, a row fetch selects an expression's columns, not the expression
  ([#770](https://github.com/ottogroup/koality/issues/770))
- BigQuery: a composite-key `DuplicateCheck` with `aggregate_at_source` is counted on fetched rows, not by
  `TO_JSON_STRING` texts, which may tell `0` from `-0` ([#771](https://github.com/ottogroup/koality/issues/771))
- MySQL, MariaDB and Postgres: the rules for filters the extensions push wrongly into their scans (a backslash, negative
  infinity, a `FLOAT`, ENUM, `citext` or `character(n)` column) also hold without a `database_accessor`, for a table
  qualified with its catalog (e.g. `src.paths`), and for a DuckDB view over such a table, into whose scan DuckDB pushes
  a filter on the view. Without an accessor, a check with such a filter reads its table's rows staged without it
  ([#713](https://github.com/ottogroup/koality/issues/713))
- SQL Server: a table qualified into an attached SQL Server while the `database_accessor` is another database (e.g. a
  DuckDB file) is filtered and computed by SQL Server's collation rules, not the accessor's: a `!=` text filter no
  longer drops `'OK'` for `'ok'` with `aggregate_at_source` ([#715](https://github.com/ottogroup/koality/issues/715))
- The rows fetched for a source query or a two-table check's side read the columns of a filter on an operator
  expression (e.g. `x * 10`) or on a column qualified with its table (`orders.x`), not the expression as a column, which
  failed the fetch; a column whose name looks like an expression (e.g. `my-col`) is still fetched as it is, by the
  table's columns ([#731](https://github.com/ottogroup/koality/issues/731))
- `adaptive_thresholds` with `result_table` in MySQL, MariaDB or Postgres: a check whose identifier, table or column
  has a backslash finds its history; the conditions of the history read with such a value aren't sent, where the
  extension wrote them unescaped, so the history was empty or the run stopped
  ([#737](https://github.com/ottogroup/koality/issues/737))
- Python API: `CheckExecutor` refuses a selection whose bundles, check types and tags all exist but together select no
  check, as `koality run` does (`KoalityError`: "No check matches the selection"), instead of a green run of none;
  `Selection.check` has the rule, `allow_empty=True` leaves it out (`koality explain` says so instead)
  ([#738](https://github.com/ottogroup/koality/issues/738))
- Python API: a closed `CheckExecutor`'s `execute_checks()`, `find_missing_columns()`, `fetch_data_into_memory()`,
  `load_to_database()` and `write_failing_keys()` raise the `KoalityError` that says it's closed, as `run()` does,
  instead of a table's error or a closed connection as each check's problem
  ([#764](https://github.com/ottogroup/koality/issues/764))
- `defaults.aggregate_at_source`: a failed check with an expression filter column (e.g. `upper(shop_id)`) gets its
  diagnostics and failing rows' keys: its rows are fetched with the columns the expression reads, not a Binder Error
  ([#758](https://github.com/ottogroup/koality/issues/758))
- A FreshnessCheck's or DateGapCheck's source query that fails names the check's table ("Failed to load the latest
  value of orders"), not its internal staged table, so `koality validate --connect` lists it once per check, not once
  per value of an identifier filter's `each` ([#759](https://github.com/ottogroup/koality/issues/759))
- Snowflake (unverified): shares and averages computed with `aggregate_at_source` are of `CAST(1 AS DOUBLE)`, not
  `1e0`, a fixed-point NUMBER there, which divided to 6 decimals, so a tiny share of failing rows was 0
  ([#752](https://github.com/ottogroup/koality/issues/752))
- Snowflake: a composite-key `DuplicateCheck` with `aggregate_at_source` counts on fetched rows, not on Snowflake's
  `TO_VARCHAR` texts, which drop a timestamp's microseconds and a FLOAT's digits
  ([#753](https://github.com/ottogroup/koality/issues/753))
- BigQuery (unverified): a filter with `>` or `>=` a number on a `FLOAT64` column, or with a NaN value, is applied in
  DuckDB only, as BigQuery dropped the NaN rows DuckDB selects (NaN is its largest number)
  ([#754](https://github.com/ottogroup/koality/issues/754))
- BigQuery (unverified): a run's results longer than BigQuery's 1 MB query limit (about 4,500) are inserted in several
  statements; keys' INSERTs are kept below it too ([#755](https://github.com/ottogroup/koality/issues/755))
- BigQuery and Snowflake (unverified): a text filter with `!=`, `NOT IN`, `NOT LIKE`, `<`, `<=`, `>` or `>=` is applied
  in DuckDB only on a column a case-insensitive collation may compare (BigQuery: one with a collation; Snowflake: any
  text column), as it would drop rows such as `'OK'` there ([#756](https://github.com/ottogroup/koality/issues/756))
- Postgres `real` and MySQL/MariaDB `FLOAT` columns: a filter selects DuckDB's rows (`x = 0.1` those of 0.1). The
  extensions compared the value they push into their scan in double precision, where the stored `0.1` isn't `0.1`, so
  `x = 0.1` reported missing data. A filter on such a column is applied in DuckDB only, and a check with it isn't
  computed at the source; the column types are read per table ([#702](https://github.com/ottogroup/koality/issues/702))
- Postgres: a filter with `=`, `!=` or a one-value `IN` on an ENUM column no longer stops the run with the extension's
  "Unsupported filter pushdown"; a filter on an ENUM column is applied in DuckDB only
  ([#705](https://github.com/ottogroup/koality/issues/705))
- Postgres `citext` and `character(n)` columns: a text filter selects DuckDB's rows, also with `aggregate_at_source`.
  Postgres compares them case-insensitively or without trailing blanks, so `!= 'ok'` dropped `'OK'` and the value at
  the source differed. They're handled as SQL Server's collations: `=`, `IN` and (on `citext`) `LIKE` are sent and
  filtered again in DuckDB, the others applied in DuckDB only, and a check with such a filter isn't computed at the
  source; the columns are looked up in Postgres's catalog ([#706](https://github.com/ottogroup/koality/issues/706))
- Postgres: a filter with negative infinity (`x > -inf`, `value: "-inf"`, also in an `IN` list) selects DuckDB's rows:
  the `postgres` extension sent it as `'inf'` in the filter it pushes into its scan, so `x > -inf` selected no rows
  and `x = -inf` the `+Infinity` ones. Such a filter is applied in DuckDB only, and a check with it isn't computed at
  the source ([#704](https://github.com/ottogroup/koality/issues/704))
- A key written twice in a mapping of a configuration or an included file (e.g. a second `checks:` of a bundle,
  which dropped the first one's checks) is a configuration error naming the key and its line, not the last one kept
  silently ([#634](https://github.com/ottogroup/koality/issues/634))
- A bundle without `checks` is a configuration error (`check_bundles.N.checks: Field required`), as the model and the
  JSON Schema declare, not a bundle of no checks (one meant to be empty, e.g. an included file still being written,
  takes `checks: []`); `koality validate` and `koality run` warn about a configuration without any check, whose run
  is green ([#635](https://github.com/ottogroup/koality/issues/635))
- `koality print` writes a date that several checks share (e.g. of a filter of the defaults) in full in each, not as
  a YAML anchor and aliases (`&id001`, `*id001`) ([#637](https://github.com/ottogroup/koality/issues/637))
- `koality run` names a check's creation error once, not again as its cause
  ([#639](https://github.com/ottogroup/koality/issues/639))
- `include` tells files apart by their identity, not their path: the including file isn't read as a bundle, and a
  file matched twice is read once, also in another case on a case-insensitive file system (macOS's default) or by a
  hard link ([#640](https://github.com/ottogroup/koality/issues/640))
- `FreshnessCheck`, `LagCheck` and `DriftCheck` no longer round their value in SQL (3 or 4 decimals) before comparing
  and storing it, so that a value just over a threshold fails it, in any unit: an age of 24 hours and a second passed
  `upper_threshold: 24` in hours and days, and a PSI of 0.00004 passed `upper_threshold: 0`. Ages and lags are
  computed from whole microseconds and divided once, and the KS statistic from whole counts, so that a value right at
  a threshold isn't moved across it by floating-point error. Stored `VALUE`s have more decimals
  ([#643](https://github.com/ottogroup/koality/issues/643))
- `ReconciliationCheck`'s relative difference of a DOUBLE or FLOAT aggregate is 0 up to 1e-12 of the larger
  aggregate, as floating-point error: the same DOUBLEs summed in another order failed thresholds of 0. That of exact
  aggregates (e.g. COUNTs, DECIMAL SUMs) is as it was. The failure message shows both aggregates with the
  digits that tell them apart (`0.6000000000000001 (0.6)`, not `0.6 (0.6)`); the docs say the absolute difference of
  DOUBLE sums needs a tolerance ([#644](https://github.com/ottogroup/koality/issues/644))
- `adaptive_thresholds` rounded a learned bound's floating-point error outwards to a whole sixth digit (0.105 became
  0.105001, 0.18 became 0.179999): a bound within a few units in the last place of a number of 12 significant digits
  is that number before it's rounded outwards ([#646](https://github.com/ottogroup/koality/issues/646))
- `SchemaCheck`'s `forbidden` names were lower-cased in Python and the table's columns in DuckDB, which disagree on
  some letters (`İ`, a final `Σ`), so a forbidden column named as configured wasn't found: both are now lower-cased
  by DuckDB ([#645](https://github.com/ottogroup/koality/issues/645))
- With `missing_data: pass`, a `RelChangeCheck` of `count` or `distinct_count` on a day without rows passed without a
  value, while a `RelCountChangeCheck` of the same counts failed with −100%: the day's count is now 0, compared with
  the thresholds as there; `sum`, `avg`, `min` and `max` still pass without a value
  ([#638](https://github.com/ottogroup/koality/issues/638))
- `QuantileCheck` of a `DECIMAL` column cut the interpolated quantile off at the column's scale (the median of 2 and
  3 was 2), and of a `FLOAT` column interpolated in 32 bits: it's now the quantile of the column as DOUBLEs
  (`column * 1e0`). `DriftCheck`'s bin edges of a `DECIMAL` or `FLOAT` column are too
  ([#664](https://github.com/ottogroup/koality/issues/664))
- `DriftCheck` with `bins` wrote the bins' quantile fractions rounded to 6 decimals, so that for e.g. `bins: 3`, 6 or
  9 an edge that is a value lay beside it (2.999998 instead of 3), which moved the value into another bin: they're
  now written exactly ([#665](https://github.com/ottogroup/koality/issues/665))
- `AverageCheck` of a `DECIMAL` or `HUGEINT` column gave another value with `aggregate_at_source` (`AVG(column * 1e0)`)
  than on the fetched rows (`AVG(column)`), which could flip a result at a threshold: both compute
  `AVG(column * 1e0)` ([#666](https://github.com/ottogroup/koality/issues/666))
- A backend's `DatabaseError` while fetching a table's rows ended the run with its bare message: it's now
  `Failed to load data for table <t>` (logged as fatal), as DuckDB's errors, and `koality run`'s message names the
  backend's error's cause too; and a missing table, with `diagnostics.key_columns` set, was fetched a second time
  without the key columns ([#595](https://github.com/ottogroup/koality/issues/595))
- `koality validate --connect` passed a column with an unterminated quoted name, e.g. `"my col` or `info.channel"`, if
  the table had the column it starts with (`my col`, `info`), and the run then failed on it: such a column, as
  DuckDB's parser reads it, is now looked up as written, so it's reported
  ([#599](https://github.com/ottogroup/koality/issues/599))
- `koality explain`, `koality print --format model|json`, `koality validate`, `koality setup`,
  `koality extensions list` and `koality init`'s header and `Wrote` line crashed with a `UnicodeEncodeError` on a
  standard output whose encoding lacks a character of the config (e.g. `日本` on a redirected one on Windows,
  cp1252): they write it as an escape (`\u65e5`, in JSON one JSON reads back), as YAML does since
  [#577](https://github.com/ottogroup/koality/issues/577); `print --format json` also a lone surrogate (`"\uDC80"`
  in YAML), which it couldn't write to any output ([#598](https://github.com/ottogroup/koality/issues/598))
- An extension from a repository DuckDB installs into its own directory (e.g. `athena` or `redshift` from
  `aws.amazon.com`) loads, as `LOAD <name> FROM <repository>`; it was installed, then not found
  ([#582](https://github.com/ottogroup/koality/issues/582))
- `koality validate --connect` reported a filter column that's an expression of the table's columns (e.g. `"d"::DATE`
  or `CAST(d AS DATE)`), which the run reads as written without a `database_accessor`, as a missing column: it now
  looks up the columns the expression references (not a lambda's parameters; none of one with a subquery), and
  reports a filter column the run can't read as written (one DuckDB's parser rejects, e.g. `info.channel = 'A` or
  `amount > 0` compared with the value, more than one expression, a parameter, a semicolon, an aggregate or a line
  comment) as invalid SQL instead of looking up the name it starts with
  ([#616](https://github.com/ottogroup/koality/issues/616))
- `koality validate --connect` reported a filter column qualified with its table's name (e.g. `orders.amount` or
  `main.orders.amount` of the table `orders`), which DuckDB reads as the table's column without a `database_accessor`,
  as the missing column `orders` ([#621](https://github.com/ottogroup/koality/issues/621))
- `koality validate --connect` reported an expression filter column (e.g. `CAST(d AS DATE)`) of a two-table check's
  side in another database as missing, though the run computes the side there: a side whose backend runs DuckDB's SQL
  (`Backend.parses_like_duckdb`, e.g. any catalog DuckDB attaches) has the expression's columns looked up, as without a
  `database_accessor`, unless its rows are fetched by name ([#624](https://github.com/ottogroup/koality/issues/624))
- A two-table check's side whose rows are fetched from another database (e.g. SQL Server with a text filter) and
  whose query, computed on them in DuckDB, names a table DuckDB lacks stopped the run as the side's table missing: it's
  now the check's error ([#623](https://github.com/ottogroup/koality/issues/623))
- An interruption while staging a SchemaCheck's column types, wrapped in a backend's `DatabaseError`, was reported as
  a fatal `Failed to load the column types` (exit code 2, with error alerts) instead of stopping the run as
  interrupted (exit code 130), as during the other staging steps
  ([#618](https://github.com/ottogroup/koality/issues/618))
- `adaptive_thresholds` couldn't read the history from a `result_table` in SQLite, which stores `DATE` and
  `INSERT_TIMESTAMP` as text: from the second run on, the run stopped before any check ran; both are now read as a
  date and a timestamp from any catalog ([#545](https://github.com/ottogroup/koality/issues/545))
- `keys_table` outside BigQuery and Snowflake was written in one INSERT of a parameter per value, which took DuckDB
  about 20 KB of memory per row to prepare (about 2 GB for 100,000 keys); it's now one INSERT of a list per column
  ([#553](https://github.com/ottogroup/koality/issues/553))
- BigQuery: `result_table` and `keys_table` were sent as written, so one with a dash in its table name or a
  double-quoted part failed after every check ran; they're now put in backticks as a check's `table` is
  ([#554](https://github.com/ottogroup/koality/issues/554))
- `FreshnessCheck` measured the age to the time the check was created, so a row loaded before its latest value was
  fetched could have a negative age; it's now measured when the check runs, to the microsecond. A run for a past day
  (`create_checks(config, day=...)`) without a date filter (or with `reference: now`) measured to the real now; it now
  measures to the end of that day, and later rows don't count ([#492](https://github.com/ottogroup/koality/issues/492))
- `ReconciliationCheck` (and `RowDiffCheck`) kept an earlier staging's error of a side in another database when staged
  again ([#507](https://github.com/ottogroup/koality/issues/507))
- A `value_set` of text and numbers still errored on an ENUM column (e.g. a Postgres enum's) or the `mssql`
  extension's text types; they're compared as text too ([#509](https://github.com/ottogroup/koality/issues/509))
- SQL Server: a `FreshnessCheck`'s latest value or a `DateGapCheck`'s rows per day with a filter on a text value
  followed SQL Server's collation (e.g. `'ok'` matched `'OK'`); the rows the filter selects there are fetched and
  computed in DuckDB instead ([#506](https://github.com/ottogroup/koality/issues/506))
- SQL Server: a `!=`, `NOT IN`, `NOT LIKE` or range filter (`<`, `>=`, ...) on a text value dropped the rows SQL
  Server's collation excludes but DuckDB keeps (e.g. `'OK'` for `!= 'ok'`), before DuckDB could filter the fetched rows
  again. Such a filter is no longer sent to SQL Server with the query of a check's rows (also a `FreshnessCheck`'s or
  `DateGapCheck`'s), only applied in DuckDB ([#526](https://github.com/ottogroup/koality/issues/526))
- SQL Server: a `ReconciliationCheck`'s or `RowDiffCheck`'s side in SQL Server (`left_accessor`, `right_accessor`) with
  a filter on a text value selected its rows by SQL Server's collation (e.g. `'OK'` for `= 'ok'`); its rows are fetched
  and filtered again in DuckDB, which computes its aggregate or compared columns. A `ReconciliationCheck`'s side then
  fetches the columns its `columns_left` or `columns_right` names (with the filters'), all without them
  ([#528](https://github.com/ottogroup/koality/issues/528))
- SQL Server: a `FreshnessCheck`'s or `DateGapCheck`'s rows fetched for a text filter lost a column name's quotes
  (e.g. `"load time"`), which made the query invalid ([#532](https://github.com/ottogroup/koality/issues/532))
- A missing table on a two-table check's side in another database didn't stop the run when its backend wrapped the
  error in a `DatabaseError`; it now does, as a `FreshnessCheck`'s or `DateGapCheck`'s source query's does
  ([#533](https://github.com/ottogroup/koality/issues/533))
- **BREAKING:** The checks reading a window of days ending on the date filter's day (`RollingValuesInSetCheck`,
  `ValueSetCheck` with `reference_days`, `RelCountChangeCheck`, `RelChangeCheck`, `IqrOutlierCheck`, `DriftCheck`,
  `DateGapCheck`) silently replaced a date filter with another operator than `=` (e.g. `>=`) by their window; they
  reject it now, so a configuration with such a date filter (also one from the defaults) fails to load
  ([#520](https://github.com/ottogroup/koality/issues/520))
- Case-insensitive collations configured in BigQuery and Snowflake aren't detected, which the docs now say, with
  `aggregate_at_source: false` for such columns; a Postgres column's nondeterministic collation doesn't change
  koality's values, which a test pins ([#508](https://github.com/ottogroup/koality/issues/508))
- A filter's `value: null` with the `=` operator, documented as IS NULL, was rejected as missing a value; a check's
  own explicit `null` is now IS NULL. A value left out, or a `null` in the defaults (a value left for each check to
  set), is still an error ([#430](https://github.com/ottogroup/koality/issues/430))
- An unquoted YAML date as a filter value (e.g. `value: 2024-01-10`) was compared as a midnight timestamp
  (`'2024-01-10 00:00:00'`), which matches nothing on a text column; it's now the date, as when quoted. An identifier
  filter's such value is now written as the date in the results' identifier too (`snapshot=2024-01-10`, before
  `snapshot=2024-01-10 00:00:00`), so adaptive thresholds start a new history for it; and `value_set` takes an
  unquoted date, which it rejected ([#432](https://github.com/ottogroup/koality/issues/432))
- A list of dates with `parse_as_date` (`IN`/`NOT IN`) and a timestamp ending in `Z` made every check raise a
  `ValueError` when created; each date of a list is now parsed, and `Z` is accepted. A value parsed as a date that
  isn't one, and a list or an explicit `null` with `=` as the date filter's value (the results' `DATE` is one date),
  are configuration errors naming the filter ([#424](https://github.com/ottogroup/koality/issues/424))
- A date filter without a value (e.g. `operator: "!="`) gave results a NULL `DATE`, so adaptive thresholds never found
  their history; their `DATE` is now the day the check runs, as without a date filter
  ([#429](https://github.com/ottogroup/koality/issues/429))
- `value_set`'s `0.0` and `1.0` became booleans and fractional numbers were rejected; numbers now stay numbers. A
  boolean with the number it equals (`true` and `1`, `false` and `0`), of which the set kept the first, is a
  configuration error ([#445](https://github.com/ottogroup/koality/issues/445))
- The docs leave out no filter operator: `NOT LIKE` is listed ([#421](https://github.com/ottogroup/koality/issues/421))
- A report's check that shared an earlier check's missing table read `No data in <table> on <date>`; it reads
  `Table <table> not found`, as the earlier check's ([#459](https://github.com/ottogroup/koality/pull/459))
- A check's error (e.g. DuckDB's `Could not convert string '…'`) carried `database_setup` variable values (`-dsv`)
  unmasked into the log, the report, the alerts and `result_table`'s diagnostics; `koality run` now masks them in an
  errored check's message and diagnostics and in the executor's warnings about failed queries, and `CheckExecutor`
  takes the values to mask (`masked_values`)
  ([#434](https://github.com/ottogroup/koality/issues/434))
- `koality run` printed a traceback for a YAML date that doesn't exist (`2023-02-30`) and a config that isn't UTF-8
  (now read as UTF-8 whatever the locale), which the other commands report in one line; and every command for
  `-o lower_threshold=²`
  ([#435](https://github.com/ottogroup/koality/issues/435))
- `koality print --format json` wrote an open threshold as `null`, which koality rejects; it's now `1e999`, which
  koality and readers parsing numbers as doubles (Python, JavaScript) read as infinity, while strict ones (e.g. Go's)
  reject it; a NaN, which JSON can't write, is an error ([#436](https://github.com/ottogroup/koality/issues/436))
- `-o monitor_only=…` and `-o filters.<name>.parse_as_date=…` were false for anything but `true`, `1` or `yes`, a typo
  too; they're now read as the configuration reads booleans (`on` is true, a typo an error)
  ([#437](https://github.com/ottogroup/koality/issues/437))
- A check-level `-o` into a nested mapping (e.g. `check_bundles.b.0.diagnostics.sample_size=5`) was turned into a
  filter and rejected; it sets the field, keeping the rest of the mapping the check inherits, and
  `filters_left.<name>`/`filters_right.<name>` set a table filter's value as `filters.<name>` does
  ([#438](https://github.com/ottogroup/koality/issues/438))
- `koality explain --format json` wrote `Infinity`/`NaN`, which strict JSON parsers reject, for a non-finite filter
  value; it writes them as strings ([#439](https://github.com/ottogroup/koality/issues/439))
- `-o check_bundles.<name>…` couldn't address a bundle whose name contains a dot; a path two bundles' names could
  be read with (bundles `v1` and `v1.2`: `check_bundles.v1.2.x`) is an error
  ([#441](https://github.com/ottogroup/koality/issues/441))
- `koality run --output` left an earlier run's report when the run stopped before its checks; it's removed, if it's
  a regular file (not e.g. `/dev/stdout` or a link) ([#442](https://github.com/ottogroup/koality/issues/442))
- `koality init --table` failed on a table with a DATE far from today (e.g. `valid_to = 9999-12-31`), whose
  `SUMMARIZE` DuckDB can't compute; DATE columns are profiled as TIMESTAMPs
  ([#433](https://github.com/ottogroup/koality/issues/433))
- `koality init --table` took a list of timestamps (`TIMESTAMP[]`) for the date column and failed, and stopped at a
  date column without dates (e.g. an all-NULL `deleted_at`); it takes the first date column with a date that isn't
  more than a year ahead (not a sentinel such as `valid_to = 9999-12-31`) and whose dates can be read
  ([#440](https://github.com/ottogroup/koality/issues/440))
- A `FreshnessCheck` on a TIMESTAMPTZ column cut the checked day in the machine's time zone but measured to the end
  of the day in UTC, so its value was off by the zone's offset (negative west of UTC); it now cuts a TIMESTAMPTZ by
  its UTC instant, in any session time zone ([#422](https://github.com/ottogroup/koality/issues/422))
- A `FreshnessCheck` on a text timestamp (e.g. from SQLite) dropped a UTC offset written in it
  (`2024-01-01T12:00:00+02:00`); read through DuckDB, it counts it, for the age and for which rows are of the
  checked day, and text without one is read as UTC ([#423](https://github.com/ottogroup/koality/issues/423))
- **BREAKING:** with `identifier_format: column_name`, a quoted identifier column (`'"shop id"'`) named the results'
  identifier field and `result_table` column with its quotes (`"SHOP ID"`, which BigQuery rejects); its quoted parts
  are unquoted (`SHOP_ID`), as in a metric name, while an unquoted one stays as it was (`meta.shop` is `META.SHOP`).
  An existing `result_table` or `keys_table` with such a column needs it renamed
  (in DuckDB `ALTER TABLE results RENAME COLUMN """SHOP ID""" TO SHOP_ID`)
  ([#420](https://github.com/ottogroup/koality/issues/420))
- A `CustomSqlCheck`'s, `ConditionCheck`'s or `ReconciliationCheck`'s SQL was cut at a semicolon in a string literal,
  and its placeholders (`{table}`, `{where}`, `{column:...}`) were replaced in literals and comments too; both now
  leave literals and comments alone ([#426](https://github.com/ottogroup/koality/issues/426))
- `RelCountChangeCheck` reported no change (0.0, passing) from no count on the days before to some on the checked
  day; it's infinity, which an `upper_threshold` fails ([#443](https://github.com/ottogroup/koality/issues/443))
- The `ReconciliationCheck` page documents that its aggregates are compared as DOUBLEs, so integers above 2^53 that
  differ may compare equal ([#425](https://github.com/ottogroup/koality/issues/425))
- Without a `database_accessor`, a filter that failed in a check's data-exists query (a misspelled column, a value
  that can't be cast, one malformed date in the data), or an `IqrOutlierCheck`'s or `DriftCheck`'s misspelled check
  column, stopped the whole run; it's that check's `ERROR`, and the other checks run. A missing table still stops
  the run ([#428](https://github.com/ottogroup/koality/issues/428))
- With a `database_accessor`, two checks naming a table in different case (`orders`, `Orders`) staged their rows
  into one DuckDB table, so one ran on the other's rows; each fetch now has its own (a mixed-case name in a staging
  schema of its own, so it keeps its name)
  ([#427](https://github.com/ottogroup/koality/issues/427))
- A `database_accessor` in another case than the attached database's name wasn't found
  ([#431](https://github.com/ottogroup/koality/issues/431))
- Writing a `result_table` to MySQL or MariaDB failed on an open threshold (infinity, which MySQL's `DOUBLE` can't
  store); it's stored as `NULL` in a table in MySQL or MariaDB, wherever the run's `database_accessor` is
  ([#447](https://github.com/ottogroup/koality/issues/447))
- Writing a `result_table` to SQL Server failed on an open threshold, as in MySQL (SQL Server's `FLOAT` can't store
  infinity); it's stored as `NULL` there too ([#450](https://github.com/ottogroup/koality/issues/450))
- A run across midnight UTC mixed two days: today was taken again for each relative date filter, result's `DATE`,
  missing data message and adaptive thresholds' history. A run now has one day, the one its checks were created on
  ([#464](https://github.com/ottogroup/koality/issues/464))
- A bundle-level `-o` into a mapping (e.g. `check_bundles.b.diagnostics.sample_size=5`, or `filters_left`/
  `filters_right`) dropped the rest of the mapping the bundle inherits from the global defaults (e.g. its
  `key_columns`); it keeps it, as a check-level one does ([#469](https://github.com/ottogroup/koality/issues/469))
- A release's docs weren't deployed when its `pypi` deployment was approved more than 10 minutes after it was
  published: the Docs workflow waited that long for its version on PyPI. The Release workflow now deploys them itself
  once it has published the version, however late the approval; a pre-release promoted to a release gets its docs
  from the Docs workflow, or from its Release run if that still awaits approval
  ([#502](https://github.com/ottogroup/koality/issues/502))
- `QuantileCheck(quantile=Decimal("NaN"))` raised `decimal.InvalidOperation`; it's a `KoalityError`, as for another
  quantile outside 0 to 1 ([#478](https://github.com/ottogroup/koality/issues/478))
- `FreshnessCheck` read a text timestamp with a space before its offset (`10:00:00 +02:00`) or a zone's name
  (`12:00:00 Europe/Berlin`) as UTC, off by its offset; it reads it in that zone, as `LagCheck` does, and a zone DuckDB
  can't read (e.g. `CEST`, or a 12-hour time's `AM` or `PM`, which was dropped) in the latest value is the check's
  error ([#481](https://github.com/ottogroup/koality/issues/481))
- A `FreshnessCheck`'s or `DateGapCheck`'s error of a failed fetch of its source query stayed for a later fetch of the
  same checks, which then succeeded ([#483](https://github.com/ottogroup/koality/issues/483))
- A `ValueSetCheck`, `ValuesInSetCheck` or `RollingValuesInSetCheck` whose `value_set` mixes text (or dates) with
  numbers or booleans (e.g. `[x, 5]`) errored on a text column; such a set is compared as text with a text column, as
  before with another one, and computed in DuckDB, not at the source
  ([#484](https://github.com/ottogroup/koality/issues/484))
- With `aggregate_at_source`, a value computed at a source comparing text by a case-insensitive collation differed
  from DuckDB's (a filter on `'ok'` also counted `'OK'` and `'ok '`). Now a check isn't computed in SQL Server if it
  has a filter on a text value, a `ValueSetCheck`'s text values or a `RangeRatioCheck`'s text bound, nor in SQL
  Server, MySQL or MariaDB if it counts distinct values; their rows are fetched
  ([#476](https://github.com/ottogroup/koality/issues/476))
- A text column the `mssql` extension types as `MSSQL_VARCHAR(n)` or `MSSQL_NVARCHAR(n)` (its default) is text: a
  `FreshnessCheck` on it failed, and `koality init` proposed no `ValueSetCheck` or `DuplicateCheck` for it
  ([#477](https://github.com/ottogroup/koality/issues/477))
- With `identifier_format: column_name`, an identifier filter on a struct's field (`META.SHOP`) named a column BigQuery
  rejects in a BigQuery `result_table` or `keys_table`: there it is `META_SHOP`. A `ReconciliationCheck`'s aggregate
  computed in BigQuery kept a trailing semicolon before a `#` comment
  ([#472](https://github.com/ottogroup/koality/issues/472))
- A stale `uv.lock` failed a release only after the `pypi` environment's approval, in its signing step, having already
  stored a build-provenance attestation of the unpublished files. The release's `build` job now checks the lock
  (`uv lock --check`), as does the Checks workflow on every pull request that changes the dependencies
  (`uv sync --locked`), and the build-provenance attestation is made after the PEP 740 signing
  ([#512](https://github.com/ottogroup/koality/issues/512))
- A release whose tag isn't `v` and `pyproject.toml`'s version (e.g. `v2.0.0` before the version's bump) failed only at
  `uv publish`, after the `pypi` environment's approval and the signing and attestation of dists of another version.
  The release's `build` job now checks the tag first ([#879](https://github.com/ottogroup/koality/issues/879))
- Docs: what `-dsv` variables are masked in, `{column:...}` in a `CustomSqlCheck`'s string literals, a date filter's
  unconvertible values with a `database_accessor`, `-o` paths of bundles named like `v1.2`, a text column compared with
  a number, the alert examples' metric names, `changes: true` with two checks of one metric, missing key columns,
  the exit code of a `SchemaCheck`'s missing table, SQLite's column types, YAML keys in a `SchemaCheck`, the options
  of every check and `koality explain`'s output said otherwise than koality does
  ([#887](https://github.com/ottogroup/koality/issues/887))
- The docs workflow ordered release tags with `sort -V`, which ranks `v1.2.0rc1` above `v1.2.0`, so after a promoted
  pre-release the final release's docs wouldn't have been deployed; tags are now compared as PEP 440 versions (a tag
  that isn't one is ignored) ([#513](https://github.com/ottogroup/koality/issues/513))
- A bundle- or check-level `-o` into a mapping it inherits (e.g. `check_bundles.b.diagnostics.sample_size=5`) no
  longer drops a global `-o` on that mapping given after it (e.g. `-o diagnostics.key_columns=id`): global overwrites
  apply first, then bundles', then checks', whatever their order on the command line
  ([#493](https://github.com/ottogroup/koality/issues/493))
- `-o diagnostics=false` (or `off`, `no`, `0`), global or a bundle's, was turned on again for a bundle or check with an
  `-o` into its diagnostics (e.g. `check_bundles.b.0.diagnostics.sample_size=5`), as `diagnostics: false` in the
  configuration isn't ([#516](https://github.com/ottogroup/koality/issues/516))
- A filter with `type: date` and the operator `LIKE` or `NOT LIKE` loaded and failed to run (with a
  `database_accessor`, stopping the run); it's a configuration error now
  ([#547](https://github.com/ottogroup/koality/issues/547))
- `ReconciliationCheck`'s relative difference divides by the left aggregate's absolute value: from a negative left
  aggregate (e.g. a `SUM` of refunds), a right one below it was a positive difference. Such a check's earlier results
  in `result_table` (e.g. the history of its `adaptive_thresholds`) have the other sign
  ([#548](https://github.com/ottogroup/koality/issues/548))
- An identifier filter with `value: null` and the operator `!=` selects `IS NOT NULL`, as other filters do; it was
  dropped, so the check read the rows with a NULL too ([#551](https://github.com/ottogroup/koality/issues/551))
- The Markdown report (`--format markdown`) shows Markdown in values and names as it is written: an image, a link or
  emphasis (e.g. in a value not in a check's set) is escaped, and a `@mention` or an issue reference such as `#1` is
  broken with a zero-width space, so posting the report doesn't notify anyone; a carriage return no longer ends a table
  row ([#562](https://github.com/ottogroup/koality/issues/562))
- `koality init --table` profiles a table none of whose date columns has a date (e.g. an always-NULL `deleted_at`) as
  one without a date column, all rows, instead of stopping; a `--date_column` without a date is still an error
  ([#560](https://github.com/ottogroup/koality/issues/560))
- `koality init --table` proposes checks for columns whose names need quoting (e.g. `my col` or `order-id`), named
  quoted (`check_column: '"my col"'`), also as the date column; they were left out without a word
  ([#565](https://github.com/ottogroup/koality/issues/565))
- The package ships a `py.typed` marker (PEP 561), as its `Typing :: Typed` classifier says: type checkers read
  koality's annotations instead of treating it as untyped; a test checks that the wheel and the sdist contain it
  ([#536](https://github.com/ottogroup/koality/issues/536))
- The identifier filters and identifier placeholder docs pages have headings, so their sections are in the table of
  contents and can be linked ([#543](https://github.com/ottogroup/koality/issues/543))
- A `result_table` or `keys_table` in a database attached `READ_ONLY`, or in a schema that doesn't exist, was refused
  only when the results were written, after every check ran; `koality validate --connect` called it valid. Both now
  report it before the checks query the source ([#552](https://github.com/ottogroup/koality/issues/552))
- An existing `result_table` or `keys_table` without a column the run writes (e.g. the identifier column after
  `identifier_format` changed) was found only when the results were written; a run and `koality validate --connect`
  now report it before the checks ([#557](https://github.com/ottogroup/koality/issues/557))
- A `log_path` that can't be written was found only by the first run with failed checks, which exited with a
  traceback; the executor and `koality validate --connect` now refuse it up front, and a failure to write it after the
  checks is reported as `Could not write the log file` ([#556](https://github.com/ottogroup/koality/issues/556))
- Importing `koality.executor` (also through `koality.report` and others) configured the root logger
  (`logging.basicConfig`), and `CheckExecutor(verbose=True)` left its logger at DEBUG level for later executors; only
  the CLI configures logging now, and sets that logger to DEBUG for `koality run --verbose`. In Python, `verbose`
  queries are logged at DEBUG level on `koality.executor`, which the application configures
  ([#555](https://github.com/ottogroup/koality/issues/555))
- With `aggregate_at_source`, one aggregate the source can't compute (e.g. a `SumCheck` of a text column) made every
  check of its table and filters fetch rows; if the source counts the rows, the aggregates are now run in parts (with
  a bound on failing parts), and only the failing ones' checks fetch rows
  ([#559](https://github.com/ottogroup/koality/issues/559))
- The Markdown report put a failed check's query in a code block that a line of three backticks in the query closed
  early, showing the rest as Markdown (images, mentions); the block's fence is now longer than any run of backticks
  in the query ([#576](https://github.com/ottogroup/koality/issues/576))
- `koality init` and `koality print` wrote non-ASCII text in YAML as escapes (`"Gr\xF6\xDFe"`); they write it as it
  is (`Größe`), as `koality print --format json` does; to a standard output whose encoding isn't UTF (e.g. a
  redirected one's on Windows, cp1252) still as escapes, which any encoding takes
  ([#577](https://github.com/ottogroup/koality/issues/577))
- With `aggregate_at_source`, a missing table that a backend reports in a `DatabaseError` (from DuckDB's catalog
  error) made its checks fetch their rows, one more query that failed the same way, instead of stopping the run at
  once ([#579](https://github.com/ottogroup/koality/issues/579))
- A malformed column fetched as rows (e.g. `"my col`, an unbalanced quote) was quietly balanced in the fetch query
  (`"my col"`), so it only failed later in the check's own query; it is fetched as written
  ([#575](https://github.com/ottogroup/koality/issues/575))
- An identifier filter with `operator: "!="` but no `column` passed validation and filtered nothing, so its check
  read the rows it was meant to drop; it's now rejected as missing a column, as a filter of another type
  ([#586](https://github.com/ottogroup/koality/issues/586))
- An identifier filter with `value: null` and `operator: "!="`, which selects the rows whose column isn't NULL, names
  its results so (`shop!=NULL`, or `!=NULL` with `identifier_format: filter_name` or `column_name`), not with
  `identifier_placeholder` as a check over every row, whose results in `result_table` and `adaptive_thresholds`'
  history they shared. In a two-table check, a table's own filter of its name that only names the results
  (`operator: "="`, no value) gives it no condition there, as a column does, so the shared one needs none
  ([#593](https://github.com/ottogroup/koality/issues/593))
- A check called again (Python API) drops an earlier call's message, e.g. of missing data, when it passes
  ([#602](https://github.com/ottogroup/koality/issues/602))
- A `RegexMatchCheck` of a column that isn't text (e.g. UUID, DATE, TIMESTAMP or a number) errored with DuckDB's
  binder error; its error now names the column's type and `cast: VARCHAR`, which matches its text as DuckDB writes it.
  The text isn't matched implicitly, as it differs by source and setting (e.g. a FLOAT64 `1.0` is `1` in BigQuery)
  ([#592](https://github.com/ottogroup/koality/issues/592))
- `koality explain` without `--connect` showed the checks a DuckDB source computes with `aggregate_at_source`, also for
  a source that compares text by a collation, casts otherwise or computes none, where a run fetches some or all of their
  rows: it now says so (in JSON, `aggregates_assume_duckdb_source`)
  ([#607](https://github.com/ottogroup/koality/issues/607))
- `AGENTS.md` named a primary command that doesn't exist (`koality --config_path`, which is `koality run
  --config_path`) and filter parameters (`{name}_filter_*`) that don't either; it now describes the `filters` mapping,
  `include`, `result_accessor` and `koality print`, and names every check type, which a unit test keeps so
  ([#627](https://github.com/ottogroup/koality/issues/627))
- The README's databases table lists the databases the docs' support table has (DuckLake, ClickHouse, files on Azure
  and Google Cloud Storage, Delta, Unity Catalog, Redshift, Databricks, Oracle), as tested there, which a unit test
  keeps so, and its commands `koality print` ([#633](https://github.com/ottogroup/koality/issues/633))
- An unquoted ISO timestamp in YAML (`2024-03-20T12:00:00Z`) as a filter value, in a `value_set` or as a
  `RangeRatioCheck` bound is the text it's written as, as a quoted one, not Python's text of a datetime
  (`'2024-03-20 12:00:00+00:00'`), which a text column of ISO timestamps doesn't match. As of a quoted one, an
  identifier filter's results get it in their `IDENTIFIER`, and at a source comparing text by a collation (SQL Server,
  MySQL, MariaDB) a range filter of it is applied in DuckDB ([#682](https://github.com/ottogroup/koality/issues/682))
- With a `database_accessor`, a value of a table's date filter column that DuckDB can't convert to a date (e.g. an
  empty text) is the `ERROR` of the checks reading that table's rows, as without one, not the run's error, which
  stopped the other tables' checks and wrote no results or report
  ([#683](https://github.com/ottogroup/koality/issues/683))
- `INSERT_TIMESTAMP` is the run's instant also in an existing `result_table` or `keys_table` whose column is a
  `TIMESTAMP WITH TIME ZONE` (e.g. Postgres' `timestamptz`, ClickHouse's `DateTime64(6, 'UTC')`) with `SET TimeZone`
  in `database_setup`, not off by the session time zone's offset, and `adaptive_thresholds` read it so
  ([#684](https://github.com/ottogroup/koality/issues/684))
- A relative date whose offset leaves the range of dates (e.g. `today-20240105`), in a filter or `--from/--to`, and a
  `--from/--to` that moves the run's day or its checks' relative dates out of it, are a configuration or usage error
  (exit code 2), not an `OverflowError`'s traceback; a window reaching before year 1 fetches all days up to its day
  ([#685](https://github.com/ottogroup/koality/issues/685))
- The report of a run that stopped after its checks (or some days') had results read as a clean run (e.g. a Markdown ✅
  and a JUnit XML without errors for a `--from/--to` run that failed on its third day): it now says so, a Markdown 💥
  headline with a line that says why, a JUnit suite `koality run` with an `<error>`, and the JSON report's `error` and
  `stopped_on`; also a run interrupted after its checks had results writes its report
  ([#648](https://github.com/ottogroup/koality/issues/648))
- The JSON report of a `--from/--to` run had only the last day's `insert_timestamp`, so the other days' checks couldn't
  be joined to their rows: each check now has the `insert_timestamp` of its own rows
  ([#649](https://github.com/ottogroup/koality/issues/649))
- A run interrupted while writing its results wrote `log_path` with its checks' result, as for a run that went through:
  its header now says `INTERRUPTED: the run was interrupted after <n> checks had results, writing them`; and an
  interruption while looking up whether `result_table` can be written was taken for a table that can't be read, and
  the run went on ([#647](https://github.com/ottogroup/koality/issues/647))
- `koality explain --bundle/--check-type/--tag` showed fetch and aggregate queries that read the columns, rows and
  aggregates of the checks it left out, and estimated their cost; it now stages and fetches for the selected checks
  only, as a run of them ([#642](https://github.com/ottogroup/koality/issues/642))
- `koality init --table` no longer proposes a threshold that can't fail: a `NullRatioCheck` with
  `upper_threshold: 1.0` (a column NULL in (nearly) all profiled rows; one NULL in 95% gets 0.99) or a
  `ValueSetCheck` with `lower_threshold: 0.0` isn't proposed, and a `RelCountChangeCheck` gets a `lower_threshold` of
  at least -0.99, or none for a day whose count fell by more than 99%; the file's header names them, as
  `init.propose_config` does in its new `notes` ([#657](https://github.com/ottogroup/koality/issues/657))
- `koality init --table` profiles a date column's latest date that isn't far ahead (e.g. not `9999-12-31`) when every
  date column's latest is, with a warning, and warns of a latest day with more than 50% fewer rows than the 7 days
  before (it may be incomplete) ([#658](https://github.com/ottogroup/koality/issues/658))
- An alert is given up after 30 seconds in all: a webhook (or a proxy) that answered a byte at a time kept the run
  waiting for as long as it sent, before its results were written, as the 10 seconds were per read; and one that
  answered with an endless body had it read into memory. A success's body isn't read now, an error's only its first
  8 KiB within 2 seconds; a server's reason phrase is logged cut to 200 characters as its body, and an answer cut
  short or that isn't HTTP (e.g. a status line received in part) not at all
  ([#677](https://github.com/ottogroup/koality/issues/677))
- Names and values from the data in an alert are shown as they are, not as markup: a Teams card escapes their
  Markdown (a value `[text](url)` was a link, `**x**` bold) and breaks a `{{DATE(...)}}` function's `{{`, and a Slack
  message sets their `*`, `_` (other than within a word), `~` and backticks apart with a zero-width space, as Slack
  has no escape for them ([#672](https://github.com/ottogroup/koality/issues/672))
- **BREAKING:** A check with a `database_accessor` (or a two-table check's `left_accessor`/`right_accessor`) run on its
  own (`check.check(con)`, e.g. one of `create_checks`) raises a `KoalityError` instead of reading the same-named table
  of the connection's current database, also for an accessor naming that database (e.g. `memory`): only `CheckExecutor`
  fetches the accessor's data, which the check reads ([#689](https://github.com/ottogroup/koality/issues/689))
- `Config.model_dump_json()` reads back with `Config.model_validate_json()`: an open threshold is written as
  `"-Infinity"` or `"Infinity"`, not as `null`, also by `model_dump(mode="json")`
  ([#690](https://github.com/ottogroup/koality/issues/690))
- **BREAKING:** `Selection(bundles="orders_eu")` selects the bundle `orders_eu`, not every bundle whose name is part of
  the text (a single name of any field is that one); and `CheckExecutor` refuses a selection naming what the
  configuration doesn't have (e.g. a misspelled bundle, or an `exclude_tags` tag no check has), as
  `koality run --bundle` does, instead of running no check and reading green
  ([#698](https://github.com/ottogroup/koality/issues/698))
- A two-table check's side computed at its source whose query names a table that doesn't exist (e.g. in a subquery of
  its aggregate) is the check's error, not the side's table missing, which stopped the run
  ([#667](https://github.com/ottogroup/koality/issues/667))
- `ValueSetCheck` with `reference_days` names its subquery `known_rows` again, not `knno_own_rows`
  ([#688](https://github.com/ottogroup/koality/issues/688))
- A run writes its results and failing rows' keys together: in one transaction where both tables are in one database
  DuckDB attaches as a catalog (a DuckDB file, DuckLake, PostgreSQL, MySQL, MariaDB, SQLite), so a run whose keys
  can't be written leaves no results behind, which running it again appended a second time; elsewhere (BigQuery,
  Snowflake, Redshift, SQL Server, two databases) the keys first, and an error after them says they were written. A
  backend's `write_run` writes both; its default calls `write_keys`, then `write_results`
  ([#679](https://github.com/ottogroup/koality/issues/679))
- Runs that create `result_table` or `keys_table` at the same time (e.g. the first runs of configurations sharing
  them) all persist their rows: a `CREATE TABLE` that loses the race, as PostgreSQL's `IF NOT EXISTS` does, uses the
  table the other run created, and MySQL and MariaDB get a plain `CREATE TABLE`, as DuckDB's extension sends `IF NOT
  EXISTS` as a `DROP TABLE IF EXISTS` first, which dropped another run's table with its rows
  ([#678](https://github.com/ottogroup/koality/issues/678))
- A write of the results or keys that finds a SQLite database locked by another run (`database is locked`) is tried
  again for about half a minute instead of losing the run's results; the docs say which result databases runs that
  overlap can share (a DuckDB file takes one process at a time)
  ([#680](https://github.com/ottogroup/koality/issues/680))
- Runs that write `result_table` and `keys_table` to MySQL or MariaDB at the same time no longer lose a run's results
  to a deadlock (`Deadlock found when trying to get lock`): the database rolled that run's transaction back, which is
  written again as a whole, for about half a minute at most
  ([#823](https://github.com/ottogroup/koality/issues/823))
- A `TIMESTAMP WITH TIME ZONE` value a check's query returns (e.g. in a failed check's diagnostics and failing keys) is
  read without Python's time zones, which Windows lacks without the `tzdata` package: it errored there
  ([#724](https://github.com/ottogroup/koality/issues/724))
- A `database_setup` ending in a `SELECT` runs it: its error, e.g. of a file a table function can't read, was never
  raised; `koality init` failed on the next query after such a setup
  ([#728](https://github.com/ottogroup/koality/issues/728))
- A check's `filters` that isn't a mapping (e.g. `filters: 5`) is a validation error, not an `AttributeError`
  ([#727](https://github.com/ottogroup/koality/issues/727))
- A configuration's JSON reads back as the configuration also with an infinite or NaN value other than a check's
  threshold (e.g. a global default's threshold, a filter's value, a RangeRatioCheck's bound, a `value_set`'s value):
  `Config.model_dump_json` writes it as JavaScript's `Infinity`, `-Infinity` or `NaN`, which pydantic and Python's
  `json` read, not as `null`; `koality print` writes a global default's `.inf`, not `null`
  ([#722](https://github.com/ottogroup/koality/issues/722))
- A date filter's day whose window or day after is beyond 0001-01-01 or 9999-12-31 (e.g. a DateGapCheck's window
  before 0001-01-02, a FreshnessCheck on 9999-12-31) is a configuration error naming the check, not an
  `OverflowError`'s traceback; `adaptive_thresholds` of a day near 0001-01-01 read the days since
  ([#699](https://github.com/ottogroup/koality/issues/699))
- `koality init` passes over DuckDB's (and Postgres') infinite dates, read as 9999-12-31 or 0001-01-01, when it chooses
  the day to profile: it profiled that day, which no row has
  ([#717](https://github.com/ottogroup/koality/issues/717))
- One rule for which errors of a check's data-exists query and, with a `database_accessor`, of its table's fetch are
  the check's `ERROR` (`_is_check_error`): those of the data (a value that can't be cast or doesn't match a date
  filter's `format`) and, but in the fetch its table's checks share, those of its SQL (binder, parser, a missing
  function or type); a missing table, an interruption and other errors (e.g. IO, a broken file) stop the run.
  Without a `database_accessor`, a filter column that's a syntax error (`amount > 0` compared with `= TRUE`) or
  calls a missing function stopped the whole run (exit code 2, no report), while `koality validate --connect`
  reported it as that check's error ([#747](https://github.com/ottogroup/koality/issues/747)); a date filter's value
  that doesn't match its `format` (where DuckDB reads it, not BigQuery, Snowflake or Redshift) stopped it with and
  without one. Each is now the `ERROR` of the checks reading those rows, and the other checks run
  ([#749](https://github.com/ottogroup/koality/issues/749))
- `koality explain` shows the time zone of a run's DuckDB session (the configuration's `time_zone`, or else UTC, with
  `--connect` the zone `database_setup` left the session in), on which the days of the queries shown depend: a
  `Time zone:` line with the `SET TimeZone` to run before a copied query, and `time_zone` and `time_zone_configured`
  in the JSON ([#762](https://github.com/ottogroup/koality/issues/762))
- `-o` gives a filter that takes a list of values (an identifier filter's `each`, `IN`, `NOT IN`, as a check's filter
  is merged from the defaults; also a check's `each: false`, for one result over all of them) a YAML list
  (`-o 'shop=[A, C]'`) instead of the one text value `[A, C]`, and an `IN` or `NOT IN` filter one value as the list of
  it; a comma outside of a list (`-o shop=A,C`), which may separate values or be part of one, is an error for `each`
  and `IN` instead of one value; also in a configuration with `variables`
  ([#763](https://github.com/ottogroup/koality/issues/763), [#855](https://github.com/ottogroup/koality/issues/855))
- With a `database_accessor`, a filter column (or a check's column) that's an expression, e.g. `upper(shop_id)`,
  `CAST(ts AS DATE)`, `id % 2` or `CASE WHEN ... END`, works: a table's fetch selects the columns DuckDB's parser
  finds in it, on which the checks compute it, instead of the expression, on whose rows every check of the table
  failed with a Binder Error; so does a diagnostics key column (e.g. `id || '-' || line`). One with a division
  (Redshift, Snowflake), `%` (BigQuery) or an array's element (all three), which the source computes otherwise, is
  applied in DuckDB only, and one with `OR` or `AND` is compared as a whole, not its last condition
  ([#765](https://github.com/ottogroup/koality/issues/765), [#860](https://github.com/ottogroup/koality/issues/860))
- Docs: with `identifier_format: filter_name` or `column_name`, every check needs an identifier filter, and the `-o`
  examples of the configuration and getting-started pages work on the pages' configurations
  ([#742](https://github.com/ottogroup/koality/issues/742), [#751](https://github.com/ottogroup/koality/issues/751));
  `identifier_placeholder` names only naming-only identifier filters' results, which need those formats, and its
  example is a valid configuration ([#750](https://github.com/ottogroup/koality/issues/750)); the docs test validates
  the YAML blocks without check bundles (e.g. only `defaults`) and runs the pages' `koality` commands through
  `koality explain` ([#750](https://github.com/ottogroup/koality/issues/750),
  [#751](https://github.com/ottogroup/koality/issues/751))
- Docs: missing data's result (four keys in Python, one `data_exists` row per table, date and result with the
  identifiers joined) ([#743](https://github.com/ottogroup/koality/issues/743)); the adaptive thresholds' example of
  checks with the same history ([#741](https://github.com/ottogroup/koality/issues/741)); `aggregate_at_source`'s cost,
  BigQuery's 10 MiB minimum, `verbose`, `identifier_placeholder`, a filter's `format` and a check's own arguments in
  the configuration page ([#744](https://github.com/ottogroup/koality/issues/744)); MaxCheck/MinCheck of a date or
  text column, the checks' configuration errors raised when the checks are created, the `explain` sample
  ([#751](https://github.com/ottogroup/koality/issues/751)); the landing page's features, check types and commands, as
  the README's ([#748](https://github.com/ottogroup/koality/issues/748)); the Unreleased entries a later one
  contradicted ([#746](https://github.com/ottogroup/koality/issues/746))
- `keys_table` outside BigQuery and Snowflake was written in one INSERT of a parameter per value, which took DuckDB
  about 20 KB of memory per row to prepare (about 2 GB for 100,000 keys); it's now one INSERT of a list per column
  of up to 10,000 rows, more batch by batch (see the entry of [#694](https://github.com/ottogroup/koality/issues/694))
  ([#553](https://github.com/ottogroup/koality/issues/553))
- A `ValueSetCheck`, `ValuesInSetCheck` or `RollingValuesInSetCheck` whose `value_set` mixes text (or dates) with
  numbers or booleans (e.g. `[x, 5]`) errored on a text column; such a set is compared as text with a text column, as
  before with another one (with `aggregate_at_source`, computed at the source as the entry of
  [#585](https://github.com/ottogroup/koality/issues/585) says)
  ([#484](https://github.com/ottogroup/koality/issues/484))
- `koality init --table 'sales."my.orders"'` names its bundle `my_orders`, not `orders"`: the table's own name, with
  other characters than letters, digits and `_` as `_` ([#768](https://github.com/ottogroup/koality/issues/768))
- A semicolon in a check's column or expression (e.g. a filter's `column: "amount; SELECT 1"`), outside quotes and
  comments, is a configuration error of `run`, `validate` and `explain`: without a `database_accessor`, the check read
  the second statement's result instead of failing. A trailing one in `sql`, `condition` or `aggregate` is still
  dropped ([#760](https://github.com/ottogroup/koality/issues/760))
- `koality validate --connect`: a problem quoting a value with a line that starts with `LINE ` (e.g. a cast's
  `Could not convert string`) is no longer cut short there; only DuckDB's quote of the query at the end is dropped
  ([#773](https://github.com/ottogroup/koality/issues/773))
- A check's filter with `IN` or `NOT IN` and an empty list is a configuration error (`koality validate` too), not
  missing data at every run; a placeholder in the defaults that the checks fill in stays valid
  ([#785](https://github.com/ottogroup/koality/issues/785))
- `-o check_bundles.<bundle>.<filter>=…` (or `.filters.<filter>`) sets a filter that only the bundle's checks have,
  not its defaults, on each of them, instead of failing with "Unknown key(s)"
  ([#786](https://github.com/ottogroup/koality/issues/786))
- `koality run` closes its executor, so a second run in the same process (e.g. Click's `CliRunner`) can attach the
  same files again; a failure to close an executor at the end of its `with` block (also of `validate --connect` and
  `explain --connect`) is logged, not raised ([#736](https://github.com/ottogroup/koality/issues/736))
- A `!!timestamp` or `!!float` that isn't one (e.g. `!!timestamp abc`), or YAML nested too deeply, is a configuration
  error with the file, line and column, also in an included file, instead of a traceback
  ([#796](https://github.com/ottogroup/koality/issues/796))
- `-o` into a mapping that a YAML alias shares (`&shop`, `*shop`) changes only the bundle or check its path names, not
  every one sharing it, as if each were written out. So too for the global defaults: a bundle whose own `filters` are
  an alias of the defaults' keeps their value with `-o shop=B`, which it took before
  ([#797](https://github.com/ottogroup/koality/issues/797))
- `-o check_bundles.<bundle>.<filter>=...` of a filter of the global defaults sets the bundle's value of it, as
  `.filters.<filter>` does, instead of failing with "Unknown key(s)"; of one that the bundle drops (`drop_filters`),
  that of its checks' own filters, by either path ([#805](https://github.com/ottogroup/koality/issues/805))
- A check made in Python (not from a configuration, which rejects it) whose column or filter has a semicolon ending its
  query is an `ERROR`, instead of running the statement after it and reading its result: a check's query is one
  statement ([#792](https://github.com/ottogroup/koality/issues/792))
- An error quoting a value with a line break isn't cut at it: a table's that `koality validate --connect` can't look up
  is shown whole, and a transient BigQuery error is retried, wherever it says so
  ([#791](https://github.com/ottogroup/koality/issues/791))
- With a `database_accessor`, an error of the data that one check causes (e.g. a date filter's `format` its column
  doesn't have, or a value of its column a SQLite table can't convert) is that check's `ERROR`, not that of every check
  of the table: after such an error, the table is fetched for fewer checks at a time, at most 16 more times, to find
  them. If they can't be told apart, and at BigQuery, Snowflake and Redshift, it stays the error of them all
  ([#804](https://github.com/ottogroup/koality/issues/804))
- Without a `database_accessor`, an error of one check (e.g. a misspelled column) in the copy staged for a filter its
  source applies otherwise than DuckDB (e.g. a backslash at MySQL) is that check's `ERROR`, not that of every check
  reading the copy ([#799](https://github.com/ottogroup/koality/issues/799))
- A column that can't be read on the rows of another check of its table (e.g. a view's cast) no longer makes all the
  table's checks an `ERROR` if each check's own rows can be read: after the shared fetch (with a `database_accessor`)
  or copy failed, the checks read the rows as they were fetched for fewer checks at a time, within the same 16 fetches.
  Not at BigQuery, Snowflake and Redshift; `key_columns` aren't fetched then, which the diagnostics say, and a
  `CustomSqlCheck` with a `{table}` not filtered by `{where}` alone stays an `ERROR`, as it reads other checks' rows
  ([#819](https://github.com/ottogroup/koality/issues/819))
- With a `database_accessor`, a diagnostics' key column that isn't fetched (e.g. a struct field `info.nope` the table
  doesn't have) no longer lists the values of another column with its flattened name (`info_nope`), or a key `info_shop`
  the table lacks those of a field `info.shop`, as the failing rows' keys, also in `keys_table`: it's a `keys_error`,
  which says why it wasn't fetched. And an expression of a struct field (e.g. a `check_column` `abs(info.amount)`) is
  computed on the field, not on a column `info_amount`; as a key column it's fetched, too
  ([#829](https://github.com/ottogroup/koality/issues/829))
- A number is compared with a JSON column's numbers as they are: DuckDB rounded them to the number's type, so 10.4 was
  within a `RangeRatioCheck`'s `max_value: 10`, equal to a filter's or a `ValueSetCheck`'s 10, and 1000 compared with
  10.5 was an error. A filter's `=`, `!=`, `IN` or `NOT IN` with a number had the same on a text or ENUM column: 10
  selected `'10.4'` (it still selects `'10'`, `'010'` and `'10.0'`). Also with `aggregate_at_source`, and in the rows
  DuckDB fetches from a source ([#838](https://github.com/ottogroup/koality/issues/838))
- A failed `IqrOutlierCheck` of a text column of numbers lists the values outside its bounds, not a binder error; of a
  JSON column, it compares them without rounding ([#839](https://github.com/ottogroup/koality/issues/839))
- A filter's value, a `RangeRatioCheck`'s bound, a `ValueSetCheck`'s set and the columns of a `RowDiffCheck` and a
  `MatchRateCheck` are compared with a column of another type by one rule, without rounding or cutting either side
  (`koality.comparison`). DuckDB rounded or cut one to the other's type, without an error. Results that change:
  - quoted numbers with an integer or `DECIMAL` column: `"10.6"` no longer equals 11, and 11 is above it
    ([#843](https://github.com/ottogroup/koality/issues/843))
  - timestamps with a `DATE` column: `"2024-01-01T12:00:00"` no longer equals the day, which is before it; and a
    timestamp's time zone with a `DATE` or `TIMESTAMP` column is no longer dropped. With a `TIME` column, a timestamp
    is an `ERROR` ([#843](https://github.com/ottogroup/koality/issues/843))
  - quoted numbers as a bound of a JSON column, which order its numbers, not their text; and `true`, which selects no
    number but 1 ([#843](https://github.com/ottogroup/koality/issues/843))
  - a `VARIANT` column, whose numbers are compared as numbers whatever their types: 10.4 was above 10.5. Ordering a
    value with one of another kind (e.g. a date with a number) is an `ERROR` that names the `cast`
    ([#841](https://github.com/ottogroup/koality/issues/841))
  - two tables' columns of different types: text or JSON `'10.4'` no longer equals 10, nor text with a time a `DATE`,
    and a `VARIANT`'s value equals the same one of another type. A `RowDiffCheck`'s join column of text and of another
    type was an `ERROR`, and one of two `DECIMAL`s, one of 38 digits, merged keys
    ([#842](https://github.com/ottogroup/koality/issues/842))
- The largest or smallest value of a `VARIANT` column is that of its numbers, whatever their types: DuckDB orders the
  values by type, so a `DOUBLE` 9.5 was above an `INTEGER` 100. It applies to `MaxCheck`, `MinCheck`, `RelChangeCheck`
  with `aggregate: min` or `max`, `ReconciliationCheck` with a `MIN` or `MAX` read or cast to a number, and the order
  of a `DriftCheck` with `method: ks` or `bins`. A column whose numbers are of one type keeps its result. A value that
  isn't a number (e.g. a date, or text) is an `ERROR` that names the `cast`, but not in a `DriftCheck`
  ([#850](https://github.com/ottogroup/koality/issues/850))
- Every check reads a `VARIANT` column's numbers as numbers, as it reads a `DOUBLE` column's
  ([#851](https://github.com/ottogroup/koality/issues/851)):
  - `SumCheck`, `RelChangeCheck` with `sum` or `avg` and a `ReconciliationCheck`'s aggregate calculate with them: DuckDB
    rounded each to an integer, so three 9.5 summed to 30. A sum of integers and `DECIMAL`s is exact, also next to one
    another ([#859](https://github.com/ottogroup/koality/issues/859))
  - equal numbers of two types, e.g. 1 and 1.0, or the `FLOAT` and the `DOUBLE` 0.1
    ([#861](https://github.com/ottogroup/koality/issues/861)), are one value: for `DuplicateCheck`,
    `DistinctRatioCheck`, `OccurrenceCheck`, `CountCheck`, `RelCountChangeCheck` and `RelChangeCheck` of distinct
    values, `ValueSetCheck` with `reference_days`, `DriftCheck`, the values diagnostics list, and an identifier
    filter's `each` with `value: "*"`
  - a `ConditionCheck`'s condition compares and calculates with them, e.g. `x > 4.6`; a `CustomSqlCheck` still runs its
    SQL as you wrote it, so cast there, e.g. `SUM(CAST(x AS DOUBLE))`
  - the SQL of a `ConditionCheck` and a `ReconciliationCheck` is run as on a column of the type the numbers have, which
    is looked up in the check's rows: a long id isn't rounded ([#857](https://github.com/ottogroup/koality/issues/857)),
    `chr(65 + x)` and `CAST(x + 1 AS VARCHAR)` take an integer as one
    ([#858](https://github.com/ottogroup/koality/issues/858)), and any function and aggregate reads fractions, e.g.
    `ARG_MIN`, `gcd` or `SUM(DISTINCT x)` ([#859](https://github.com/ottogroup/koality/issues/859)). Numbers of several
    types are read as the one that holds them all, e.g. ids and 1.5 as `DECIMAL`s; where there's none, a number that a
    `DOUBLE` would round is an `ERROR` that names the `cast`
- A `VARIANT`'s whole `DOUBLE` or `FLOAT`, or its integer, is compared exactly with a `DOUBLE` or `FLOAT` column, a
  filter's value or an integer column, as two such columns are: a `RowDiffCheck` or `MatchRateCheck` found the `BIGINT`
  1152921504606846976 unequal to the same `DOUBLE`, and the `DOUBLE` of it didn't meet the filter
  `id = 1152921504606846976` ([#878](https://github.com/ottogroup/koality/issues/878))
- A `VARIANT`'s integer or `DECIMAL` is compared with each of a filter's values, a `ValueSetCheck`'s set and a
  `RangeRatioCheck`'s bound as its values are told apart, by up to 18 decimals, and a float with each as a column of its
  type, not all as DOUBLEs or with 9 decimals: `"1234567890123456.7"` was found in 1234567890123456.78, and
  2.000000000001 was in the set `[9007199254740993, 2]` ([#921](https://github.com/ottogroup/koality/issues/921))
- A `VARIANT`'s numbers from 1e19 that differ only by a fraction are different values, for `CountCheck` with
  `distinct`, `DuplicateCheck`, `DistinctRatioCheck`, `OccurrenceCheck` and a comparison with a number of another type,
  as in 1.1.0 ([#922](https://github.com/ottogroup/koality/issues/922))
- A number added to a `VARIANT` column after its type was looked up, which that type doesn't hold, is the documented
  `ERROR`: a long id next to `DOUBLE`s, or a `DECIMAL` of 17 or more digits with a fraction next to integers, was
  rounded ([#923](https://github.com/ottogroup/koality/issues/923))

### Security

- `include` reads only files in the including configuration's directory or below, symlinks resolved, so that
  `koality validate` of a configuration someone else wrote (e.g. a pull request's) reads only its own tree: a path
  elsewhere (`..`, an absolute path, a symlink out of it) is an error, and a glob's match through a symlink out of it
  is left out, whether or not the file exists, unless `--include-outside` (of `run`, `validate`, `explain`, `print`,
  `setup`; `include_outside=True` in Python) allows them. An included file's YAML error names its line and column
  without quoting its text, which may be a secret's, e.g. of `.git/config`
  ([#777](https://github.com/ottogroup/koality/issues/777))
- `include` patterns search a directory once, however many symlinks lead to it, and none outside the configuration's
  directory: with a symlink cycle in the tree, or a symlink to `/`, `include: "**/*.yaml"` made `koality validate` hang
  or walk the whole file system ([#795](https://github.com/ottogroup/koality/issues/795))
- The error of an included file that isn't recognizably a bundle (e.g. JSON credentials in the configuration's tree)
  doesn't quote its keys and values, but suggests the closest valid name; a file with a bundle's keys alone and a check
  of a known `check_type` (or none, with only known options) is quoted as the configuration's own bundles are
  ([#794](https://github.com/ottogroup/koality/issues/794))
- Nested YAML aliases (`&l1 [*l0, *l0]`, `&l2 [*l1, *l1]`, ...) as a `check_type`, a bundle's name or a filter's value,
  or as merges (`<<: [*l1, *l1]`), no longer take twice the time and memory, or more, with each level, so a few lines
  can't hang `koality validate`; an alias inside what it names (`&a [*a]`) is a configuration error with its line and
  column, not a traceback ([#814](https://github.com/ottogroup/koality/issues/814))
- A merge list (`<<: [*strict, *lenient]`) is read the same with every version of PyYAML: the first mapping that has a
  key gives its value, also if a mapping is merged twice, for which PyYAML 6.0.5 takes a later mapping's
  ([#880](https://github.com/ottogroup/koality/issues/880))
- A query's error quoting a value of the data (e.g. a cast's `Could not convert string '...'`), and a webhook's answer
  to a failed alert, are logged and reported with their control characters escaped as a failed check's diagnostics
  show values (e.g. `\x1b`, `\n`): in the log, the `log_path` file, the Markdown report and the error of
  `koality run`, an escape sequence of the data could clear the terminal, and a line break add lines of its choosing,
  e.g. a forged log line or a GitHub Actions workflow command (`::error ...`). The CLI's log escapes a traceback's
  messages too (`koality.utils.EscapingFormatter`); a record's `exc_info` stays the error, for an application's
  handlers
  ([#739](https://github.com/ottogroup/koality/issues/739), [#712](https://github.com/ottogroup/koality/issues/712))
- CI: the CodeQL workflow grants no permissions at the workflow level, where a job added without its own would have
  had `security-events: write` ([#651](https://github.com/ottogroup/koality/issues/651))
- MySQL and MariaDB: a filter's text value with a backslash (e.g. a Windows path) on a table of the
  `database_accessor` (or a two-table check's side there) can't change the statement sent to the server any more, and
  selects DuckDB's rows. The `mysql` extension wrote it unescaped into the filter it pushes
  into its scan, where MySQL reads a backslash as an escape: other rows, a syntax error, or, with
  `aggregate_at_source`, a value (e.g. from a `database_setup` variable) that ended the literal and added a condition
  (`OR 1=1`). Such a filter is applied in DuckDB only, and a check with it isn't computed at the source; a backend says
  per filter whether its source applies it as DuckDB does (`SqlDialect.filter_at_source`)
  ([#701](https://github.com/ottogroup/koality/issues/701)). So too at Postgres, which reads a backslash so with
  `standard_conforming_strings` off ([#716](https://github.com/ottogroup/koality/issues/716))
- An alert URL that Python's `urlsplit` rejects (e.g. an unclosed `[`, a character NFKC changes in a
  `user:password@`, or a password with an unencoded `?` or `#`) no longer raises out of sending, which skipped the
  other destinations and logged the URL's netloc with its password: that destination's failure is logged without the
  URL. A server's error repeating the URL's path or query (of 8 or more characters), a path segment or a query
  value alone (of 16 or more), also percent-decoded, or a `user:password@`'s password (of 4 or more) is masked too
  ([#417](https://github.com/ottogroup/koality/issues/417))
- An alert URL whose user or password has an unencoded `?`, `#` or `/` after a number or nothing (e.g.
  `https://ci:12?SECRET@hooks.example/x`) was sent to the wrong host (`ci`, port 12) with the rest of the secret in
  its query. An `@` after a host without a dot (not `localhost` or an IP), as of such a user or password, is now a
  failure to send that alert; an `@` after a host's name, e.g. in a query, is still accepted. Such a URL is valid as
  written, so this is a guess: a user name with a dot (`first.last:12?…`) isn't caught, and an alert to a service's
  dotless host (`http://relay/x?to=a@b.example`) isn't sent; percent-encode `?`, `#` and `/` in a user or password
  ([#461](https://github.com/ottogroup/koality/issues/461))
- An alert URL these entries reject, written in the configuration (not `${VAR}`), is a configuration error, so
  `koality validate` reports it and `koality run` stops before its checks, instead of only that alert failing after
  them; but for the guess of a user above, which fails only that alert
  ([#417](https://github.com/ottogroup/koality/issues/417))
- An alert URL with a control character inside (e.g. a secret wrapped across lines in an environment variable) is no
  longer sent and its path logged unmasked: it's a failure to send, logged without the URL; whitespace around it (e.g.
  a trailing line break) is dropped ([#418](https://github.com/ottogroup/koality/issues/418))
- The release and docs workflows restore no uv cache (a manual run of either restored one, possibly from `main`'s
  scope, before building the package or the docs), and every workflow pins its actions by commit SHA (with the
  version in a comment, kept up to date by Dependabot) instead of by tag; zizmor requires SHA pins and runs its
  `cache-poisoning` audit again (it flags an `enable-cache: true` there, not a missing `enable-cache: false`)
  ([#462](https://github.com/ottogroup/koality/issues/462))
- The release job publishes to PyPI only in the `pypi` environment, which needs a maintainer's approval and a `v*`
  tag; PyPI's trusted publisher accepts only that environment ([#462](https://github.com/ottogroup/koality/issues/462))
- The Tests and Coverage jobs, which can get Google Cloud credentials, restore no uv cache either
  ([#488](https://github.com/ottogroup/koality/issues/488))
- The GitHub Actions recipe pins its actions by commit SHA, as the repository's workflows do; a test keeps the pins of
  the actions both use the same ([#489](https://github.com/ottogroup/koality/issues/489))
- zizmor runs in CI with the workflow's read-only token, so its online audits check the SHA pins too (that a commit
  belongs to the action's repository and matches its version comment)
  ([#490](https://github.com/ottogroup/koality/issues/490))
- Releases carry attestations that their wheel and sdist were built from this repository by its release workflow: PEP
  740 attestations uploaded with them to PyPI, and a build-provenance attestation on GitHub; "Verifying a release" in
  the docs shows how to check them with `pypi-attestations verify pypi` and `gh attestation verify`
  ([#496](https://github.com/ottogroup/koality/issues/496))
- `database_setup` variable values (`-dsv`) are masked in what backends log (BigQuery's warning that it retries a
  failed query, Snowflake's about a `result_table` it can't find; `Backend.masked_values`, set by the executor)
  ([#465](https://github.com/ottogroup/koality/issues/465)), and in what `koality init`, `validate --connect` and
  `explain --connect` log, as `koality run` does ([#469](https://github.com/ottogroup/koality/issues/469))
- A server's error about an alert masks the alert URL's user (e.g. a token as `https://<token>@host/…`) and the HTTP
  reason phrase too. A short user, path segment or query value (under 16 characters) with a letter and a digit, as a
  secret has, is masked alone, as a whole word (`invalid key Ab3x9Q` for `?key=Ab3x9Q`); a short password without
  both only as a whole word (a password `pass` garbled `password`), others anywhere, as before. `koality validate`
  warns about an alert that won't be sent for the guess of a user (an `@` after a host without a dot, e.g.
  `http://relay:8080/notify?to=team@corp.example`), also for a `${VAR}` URL whose variable is set
  ([#466](https://github.com/ottogroup/koality/issues/466))
- The release builds the wheel and sdist in a job that can't get an OIDC token, so the build backend and its
  dependencies can't publish or attest anything; a job in the `pypi` environment attests and publishes them, running
  none of their build code ([#503](https://github.com/ottogroup/koality/issues/503))
- The docs workflow builds the site in a job that can't get an OIDC token and deploys it from a job in the
  `github-pages` environment that runs none of the docs toolchain
  ([#514](https://github.com/ottogroup/koality/issues/514))
- A server's error about an alert masks the base64 credentials of the basic authentication an alert URL's
  `user:password@` is sent with (also JSON-escaped or percent-encoded), which a server echoing the request's headers
  repeats ([#498](https://github.com/ottogroup/koality/issues/498))
- `koality run` masks `database_setup` variable values (`-dsv`) in the tracebacks it logs when it can't attach or
  detach its staging catalog, collect the checks' records for an error alert or send the alerts
  ([#501](https://github.com/ottogroup/koality/issues/501))
- The GitHub Actions recipe restores no cache (no uv cache, no cache of DuckDB's extensions) in its job, which holds
  the warehouse's credentials ([#497](https://github.com/ottogroup/koality/issues/497))
- A `database_setup` variable value with a quote is masked in each spelling: as given, with `''` read as `'` and with
  `'` doubled, and so for `"`. A value passed SQL-escaped (`-dsv "TOKEN=Pa55''word"`, for `'${TOKEN}'`) was shown
  unmasked in DuckDB's errors, which repeat it with one `'`; the docs say that a value is inserted as text, so a `'` in
  it is doubled inside a SQL string ([#625](https://github.com/ottogroup/koality/issues/625))
- Dependabot proposes a version only once it's a week old (`cooldown`), so a compromised release can be noticed and
  yanked first, and zizmor (`poe check_githubactions`) audits `.github/`, Dependabot's configuration too, not only the
  workflows. The Coverage, Docs and Release workflows grant no permissions at the workflow level (`permissions: {}`);
  each job grants its own ([#626](https://github.com/ottogroup/koality/issues/626))
- An alert's failure logged a proxy's error that repeats the request's `Proxy-Authorization` with the proxy's
  credentials (`HTTP_PROXY`'s or `HTTPS_PROXY`'s `user:password`, base64): they're masked as the alert URL's are
  ([#673](https://github.com/ottogroup/koality/issues/673))
- A `database_setup` variable's value of several lines (e.g. a key passed with `-dsv`) is masked in the traceback of an
  exception group, too, where Python starts each of its lines with the group's margin (`    | `)
  ([#772](https://github.com/ottogroup/koality/issues/772))
- `koality validate --connect` masks a `database_setup` variable's value of several lines in the problems it lists,
  and in the error of a table it can't look up, which showed the value's lines joined, or its first one
  ([#790](https://github.com/ottogroup/koality/issues/790))
- The part of a `database_setup` variable's value (`-dsv`) that an error or a plan shows is masked too: a line of a
  value of several lines (e.g. of a key, in DuckDB's quote of a failing `database_setup`), what's next to a cut in an
  error or a plan, and a word the error names, e.g. what follows a quote or a space in a password; also of a value that
  has another's in it. So is a value as Python's `repr` or a URL writes it, a bucket's URL as DuckDB requests it, and a
  database file's path as the warning of a file that an ATTACH created shows it. A `-dsv` without a `=` isn't repeated
  in its error
  ([#810](https://github.com/ottogroup/koality/issues/810))
- `masked_values` are masked for Python callers, too, in the problems `CheckExecutor.find_missing_columns()` returns
  for `result_accessor`, `result_table` and `keys_table`, in the plans and their errors `koality.explain.explain()`
  returns, and in the logged error of a table whose columns can't be looked up
  ([#811](https://github.com/ottogroup/koality/issues/811))
- Docs: give a CI job that validates configurations from others a time limit (the GitHub Actions recipe has one): a
  small file can list millions of checks through YAML aliases ([#824](https://github.com/ottogroup/koality/issues/824))

## [1.1.0] - 2026-12-08

### Removed

- A check without thresholds (neither `lower_threshold` nor `upper_threshold`, from the check or the defaults), which
  would pass on every non-NULL value, is now a configuration error naming each such check by its bundle and index,
  instead of a warning: set a threshold, or `monitor_only: true` to only record the value. It doesn't apply to a check
  with `adaptive_thresholds`, nor to `IqrOutlierCheck`. `Config.thresholds_warning()` is removed with the warning
  ([#409](https://github.com/ottogroup/koality/issues/409))

## [1.0.0] - 2026-12-08

koality 1.0 is the first stable release: from here on, the configuration format, the CLI and the documented Python
API follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html), so a breaking change waits for 2.0. Since
0.14.0, it gained 11 check types (24 in all), `koality init`, `validate --connect`, `explain` (with BigQuery's cost
estimate), `extensions` and `schema`, reports in Markdown, JSON and JUnit, alerts to Slack, Teams and webhooks,
adaptive thresholds, diagnostics and the keys of failing rows, computing aggregates at the source, tested support for
PostgreSQL, S3 and Iceberg, and an Athena backend.

**Upgrading from 0.14:** read the entries marked **BREAKING** below, and `koality validate` your configurations:
unknown keys, duplicate bundle names and other mistakes 0.14 ignored are now errors; YAML is read as YAML 1.2 (an
unquoted `yes`/`no`/`on`/`off` is text); dots in `table` always separate name parts, and a name without a catalog or
schema is read from the `database_accessor`'s; `koality run` exits with `1` if a check fails and `2` on an error;
koality needs DuckDB 2 (`duckdb>=2.0.1,<3`).

### Added

- `koality --version` shows koality's version and the DuckDB version it runs on, e.g. `koality 1.0.0 (DuckDB 2.0.1)`
- `koality explain --connect` adds up the bytes of BigQuery's dry runs to the run's estimate: the bytes processed and
  billed (at least 10 MiB per query), with `--price-per-tib` their cost, and with `--compare-aggregate-at-source` the
  same with `defaults.aggregate_at_source` the other way; in JSON, `cost` and each query's `bytes_processed` and
  `bytes_billed`. A backend says a query's bytes with `Backend.plan_estimate` and its minimum with
  `min_billed_bytes` ([#405](https://github.com/ottogroup/koality/issues/405))
- `AthenaBackend` for an Amazon Athena catalog attached by AWS's `athena` extension: it reads as the default backend and
  refuses a `result_table` or `keys_table` in Athena's catalog, which is read-only, before any check queries it
  (`Backend.write_problem`, also reported by `validate --connect`,
  [#400](https://github.com/ottogroup/koality/issues/400)); a backend registered for `duckdb` doesn't apply to Athena,
  one registered for `athena` does ([#401](https://github.com/ottogroup/koality/issues/401)); opt-in live tests
  (`poe test_athena_live`) exist but haven't been run, as there's no Athena emulator or AWS account
  ([#189](https://github.com/ottogroup/koality/issues/189))
- An extension's `repository` can be a repository host DuckDB knows, e.g. `aws.amazon.com` for AWS's `athena`
  extension, which reads tables through Amazon Athena (documented, not tested yet:
  [#189](https://github.com/ottogroup/koality/issues/189)); it was passed to DuckDB as a URL
- `koality extensions install NAME[@REPOSITORY]...` installs and loads DuckDB extensions by name, without a
  configuration (e.g. in a Docker image that runs many configurations), and `koality extensions list` shows the
  installed ones ([#384](https://github.com/ottogroup/koality/issues/384))
- `defaults.aggregate_at_source`: with a `database_accessor`, the values of aggregate checks (`CountCheck`,
  `NullRatioCheck`, `AverageCheck`, `MinCheck`, `MaxCheck`, `SumCheck`, `StddevCheck`, `StringLengthCheck`,
  `ValuesInSetCheck`, `RollingValuesInSetCheck`, `RangeRatioCheck`, `RegexMatchCheck`, `DuplicateCheck`) are computed at
  the source, one query per table and filters (a rolling check's over its window's days) in its SQL, instead of fetching
  their rows (in BigQuery, not `MinCheck` and a `RangeRatioCheck` without `max_value`, whose NaN values BigQuery orders
  otherwise, [#385](https://github.com/ottogroup/koality/issues/385)); one that fails or warns has its rows fetched
  afterwards for its diagnostics and failing rows' keys, so a passing run fetches none
  ([#238](https://github.com/ottogroup/koality/issues/238)). It's off by default: on a source that bills per query (e.g.
  BigQuery), it can cost more, e.g. for a table also scanned for checks it doesn't cover, or with several sets of
  filters; the docs say when, and `koality explain --connect` shows each query's bytes to compare
- Docs: a timeout for BigQuery queries, `SET bq_query_timeout_ms` in `database_setup`, so a query job that never
  completes fails the run instead of hanging it; a live test checks that it fails the read and isn't retried
  ([#374](https://github.com/ottogroup/koality/issues/374))
- `koality explain --connect` plans each BigQuery fetch query with a dry run: BigQuery validates it without running
  it, for free (an invalid query, e.g. with a missing column, is reported at it), and the plan shows the bytes it
  would process, which a run is billed for ([#373](https://github.com/ottogroup/koality/issues/373))
- `defaults.keys_table` (and `keys_limit`, 10,000 by default): a table to append the keys of failed checks' failing
  rows to, a row each with the result's date, metric, table, identifier and column and the keys as JSON (`KEYS`),
  written like `result_table` by the DuckDB and BigQuery backends (`Backend.write_keys`)
  ([#368](https://github.com/ottogroup/koality/issues/368))
- `ReconciliationCheck`: the difference of an `aggregate` (e.g. `COUNT(*)` or `SUM(amount)`) between two tables,
  relative (`(right - left) / left`) or absolute, each table with its own filters as in a `MatchRateCheck`, e.g. a
  load's target against its source; a failed check lists both aggregates
  ([#237](https://github.com/ottogroup/koality/issues/237)). With `left_accessor` or `right_accessor`, a table can
  be in another attached database (e.g. a Postgres source against a BigQuery target), whose aggregate is computed
  there ([#370](https://github.com/ottogroup/koality/issues/370))
- `diagnostics.key_columns` (e.g. `[order_id]`): a failed check whose rows fail one by one (`NullRatioCheck`,
  `RegexMatchCheck`, `ValuesInSetCheck`, `RollingValuesInSetCheck`, `RangeRatioCheck`, `DuplicateCheck`,
  `ConditionCheck`) also lists the keys of up to `sample_size` failing rows (`keys` in its diagnostics, and in the
  JUnit and Markdown reports); with a `database_accessor` they're fetched with its columns
  ([#236](https://github.com/ottogroup/koality/issues/236))
- `severity: warning`, an option of every check: crossing its thresholds gives `WARN` instead of `FAIL`, which is
  reported (a `warned` count in the reports' summary, a Warnings section in Markdown), written to the log file and
  alerted (`warn`, a new default of an alert's `on`), but doesn't fail the run; missing data and errors still do,
  and `monitor_only` wins over it ([#239](https://github.com/ottogroup/koality/issues/239))
- `ConditionCheck`: the share of rows meeting a SQL `condition` across their columns (e.g.
  `delivered_at >= ordered_at`); a row whose condition is NULL doesn't meet it, and a failed check lists the most
  frequent combinations of its `columns` among the rows that don't
  ([#235](https://github.com/ottogroup/koality/issues/235))
- `{column:info.shop}` in a `CustomSqlCheck`'s `sql`: a column under the name the query reads it by, also a struct
  field fetched as `info_shop_1` next to a column `info_shop`, and fetched even if `columns` doesn't list it
  ([#357](https://github.com/ottogroup/koality/issues/357))
- `metric_name`, an option of every check: its metric name instead of the generated one (e.g. `price_range_ratio`), to
  tell apart two checks that would share it ([#240](https://github.com/ottogroup/koality/issues/240))
- `CheckExecutor(config, writes_log=False)` for an executor that doesn't run the checks (e.g. to call
  `find_missing_columns()`): it never writes `log_path`, also when its `database_setup` fails, which replaced the
  latest run's log file; `validate --connect` and `explain --connect` use it
  ([#303](https://github.com/ottogroup/koality/issues/303))
- `defaults.log_mode`: `overwrite` (the default) writes the latest run's failures to `log_path` as before, `append`
  adds a block per run (also for a run without failures), so the file is the history of the runs; docs/results.md
  specifies the log file ([#301](https://github.com/ottogroup/koality/issues/301))
- `RollingValuesInSetCheck` takes `rolling_days`, the days before the checked day in its window (14 by default), and
  `RelCountChangeCheck` takes `distinct` (`true` by default; `false` counts all of a column's non-NULL values, as
  `<column>_value_count_change`). Neither is taken from the defaults, so existing configs keep their results
  ([#125](https://github.com/ottogroup/koality/issues/125))
- `SchemaCheck`: the number of `expected` columns (each with its type, as the database names it) that a table lacks
  or has with another type; with a `database_accessor`, only the column types are fetched, through the new
  `Backend.column_types` ([#124](https://github.com/ottogroup/koality/issues/124))
- New checks: `SumCheck`, `StddevCheck`, `QuantileCheck` (`quantile`), `StringLengthCheck` (the `min`, `max` or `avg`
  length, as the required `aggregate`) and `RangeRatioCheck` (the share of values from `min_value` to `max_value`);
  `DuplicateCheck` takes `check_columns` for a composite key ([#124](https://github.com/ottogroup/koality/issues/124))
- `DriftCheck`: how much a column's distribution on the checked day differs from the `reference_days` days before,
  as the Population Stability Index (`method: psi`, per value or, with `bins`, per quantile bin) or the
  Kolmogorov-Smirnov statistic (`method: ks`); a failed PSI without `bins` lists the values whose share changed the
  most ([#123](https://github.com/ottogroup/koality/issues/123))
- `CustomSqlCheck`: the value of your own SQL query (`sql`, with `{table}` and `{where}` for the check's table and
  filters) under the metric name `name`; with a `database_accessor`, its `columns` (or all) are fetched
  ([#122](https://github.com/ottogroup/koality/issues/122))
- `FreshnessCheck`: the time (in the required `unit`: `minutes`, `hours` or `days`) since the latest value of a
  timestamp or date column, to the end of the date filter's day or `reference: now`; it works when the checked day has
  no rows, and with a `database_accessor` fetches only the latest value
  ([#121](https://github.com/ottogroup/koality/issues/121))
- Adaptive thresholds: a check's `adaptive_thresholds` (`method: iqr | zscore | pct_change`, `window_days`,
  `factor`, `how`, `min_history`) set its thresholds from its own earlier values in `result_table`, within its
  configured thresholds; until `min_history` values exist, only those apply. The applied thresholds are persisted
  ([#120](https://github.com/ottogroup/koality/issues/120))
- `CheckExecutor.run()` runs the checks; calling the executor (`executor()`) still works, as an alias. `koality run`
  and `koality init` call `run()`, so a subclass or test that overrides or patches `__call__` must override or patch
  `run` instead ([#215](https://github.com/ottogroup/koality/issues/215))
- Alerts: `defaults.alerts` posts a message to Slack, Microsoft Teams (an Adaptive Card) or any webhook (the JSON
  report) when checks fail or error, with the counts and the failed checks' messages; a bundle's `defaults.alerts`
  replaces them, `${VAR}` in the URL reads an environment variable, and a failure to send is only logged.
  `koality run --no-alerts` sends none ([#119](https://github.com/ottogroup/koality/issues/119))
- Reports: `koality run --format json|junit|markdown [--output PATH]` writes the run's results, with each check's
  value, thresholds, message and diagnostics: JSON for tools, JUnit XML for CI systems (a test case per check),
  Markdown for people (e.g. `$GITHUB_STEP_SUMMARY`). In Python, `koality.report.render`
  ([#118](https://github.com/ottogroup/koality/issues/118))
- Diagnostics for failed checks: one more query on the check's data shows what made it fail, e.g. the values not
  in a set or not matching a pattern, the repeated values, the NULL rows per identifier, the values beyond a
  `MaxCheck`'s or `MinCheck`'s threshold, the day's IQR outliers, with their counts. They're appended to the
  failure message (so the log and `log_path`) and are in the result as `DIAGNOSTICS` (for an error: the query and
  the error), not in `result_table`. Configured per check or in the defaults: `diagnostics: {enabled, sample_size}`
  (on, 10 values, by default) or `diagnostics: false` ([#117](https://github.com/ottogroup/koality/issues/117))
- Documentation: a quickstart (`init`, `validate`, `explain` and `run` on an in-memory sample table, tested as
  written), a page per check type (an example, its options, its value, the SQL it generates, which a test keeps
  current, and its pitfalls), a results page (result fields, the result table, exit codes, the log file), a
  databases overview (what's supported and tested where, credentials and secrets), and recipes for GitHub Actions
  and Airflow. A test validates every configuration with checks in the docs, with koality and the JSON Schema
  ([#116](https://github.com/ottogroup/koality/issues/116))
- A JSON Schema of the configuration, published at https://ottogroup.github.io/koality/schema.json and printed by
  `koality schema`, for completion and inline validation in editors (with a `# yaml-language-server: $schema=…` line,
  which `koality init` writes). A check requires only its `check_type` in the schema, as its other fields may come from
  the defaults ([#115](https://github.com/ottogroup/koality/issues/115))
- `koality init` writes a starter configuration: `--template` a commented example, `--table` checks proposed
  from a table's data (a `CountCheck`, a `RelCountChangeCheck` on its date column, a `NullRatioCheck` per column,
  a `ValuesInSetCheck` per text column with few values, a `DuplicateCheck` per unique key-like column), profiled
  on the rows of its latest date, with thresholds set around their results there, so the configuration passes
  on the data it was generated from. `--extension name[:repository]` installs and loads an extension first (e.g.
  `bigquery:community`) and declares it in the configuration ([#114](https://github.com/ottogroup/koality/issues/114))
- A docs page for AWS data (Databases → AWS): Parquet/CSV files on S3 through views and `database_accessor: memory`
  (each file read once per run), and Iceberg tables in the AWS Glue Data Catalog, Amazon S3 Tables or a REST
  catalog, with credentials through `credential_chain`. The contract suite tests reading S3 views once through
  the `memory` accessor and writing results to an Iceberg table. Athena is tracked separately
  ([#113](https://github.com/ottogroup/koality/issues/113), [#189](https://github.com/ottogroup/koality/issues/189))
- PostgreSQL is officially supported, through DuckDB's `postgres` extension: a docs page (Databases → PostgreSQL)
  shows the configuration with a secret, the types of a `result_table` written to Postgres, and what Postgres runs
  (DuckDB pushes the columns and filters down). The contract suite tests writing results to Postgres, in its
  default and in a named schema ([#112](https://github.com/ottogroup/koality/issues/112))
- The docs show the version they were built from: a release's docs show it in the header (e.g. "Koality 1.0.0"),
  and docs built from another ref, e.g. by a manual run of the release workflow from `main`, say in a banner
  that they describe the development version (e.g. `main @ 8fa1db6`), which may differ from the latest release
  ([#176](https://github.com/ottogroup/koality/issues/176))
- `koality explain` shows what `koality run` would do without reading data: per check its bundle, type, tables,
  thresholds, filters after defaults and overwrites, and its SQL, plus the query that fetches each source table.
  `--bundle` and `--check-type` select checks, `--format json` writes JSON, and `--connect` runs `database_setup` to
  write the SQL for the attached database and add DuckDB's plan of each fetch query (or, without a `database_accessor`,
  each check's query) (`Backend.plan`, None by default, so e.g. BigQuery's queries aren't sent anywhere); a query that
  can't be planned is reported with the rest of the explanation. The executor's fetch query is built by
  `executor.fetch_query` from `executor.data_requirements` ([#111](https://github.com/ottogroup/koality/issues/111))
- A unit test runs the ```` ```python ```` examples in the docstrings and checks them with ruff and ty, so an
  example with a renamed, removed or wrongly typed argument fails. The examples import what they use, so they can be
  copied as they are ([#154](https://github.com/ottogroup/koality/issues/154))
- `koality validate --connect` runs `database_setup` and checks that every table and every check, filter, join and
  date column the checks read exists, reporting all missing ones at once with their bundle, check and column. It
  uses the new `Backend.columns(table)`, which reads no rows (BigQuery: the dataset's `INFORMATION_SCHEMA.COLUMNS`)
  ([#110](https://github.com/ottogroup/koality/issues/110))
- Declare DuckDB extensions in a config's `extensions` (a name, or `{name, repository}`), with an optional
  `extension_directory`: koality installs each one that is missing and loads it before `database_setup`, with a clear
  error when an extension can't be downloaded or doesn't load with the installed DuckDB version. The new
  `koality setup` command installs them without running checks (e.g. while building a Docker image), so
  `koality run` then needs no network access for them; `--force` reinstalls them
  ([#109](https://github.com/ottogroup/koality/issues/109))
- `BigQueryBackend.query_options`: named arguments passed to every `bigquery_query` call, e.g.
  `{"use_rest_api": True}` in a subclass to read results through the REST API instead of the Storage Read API
- The backend contract suite also runs against emulated services (Postgres, Parquet and CSV files on S3 via moto,
  Iceberg REST, BigQuery emulator), started with testcontainers: opt-in with `poe test_services` and the
  `services` dependency group, and run in CI ([#107](https://github.com/ottogroup/koality/issues/107))

### Changed

- **BREAKING**: a `MatchRateCheck`'s `filters_left` or `filters_right` filter merges into the shared filter of its
  name key by key, as the defaults merge into a check: `filters_left: {partition_date: {value: "2024-01-30"}}` keeps
  the shared filter's column and type. It replaced it as a whole, so such an override was dropped without a word
  (since [#348](https://github.com/ottogroup/koality/issues/348), rejected). A filter there that restates the column
  but leaves out `operator`, `type` or `parse_as_date` now takes the shared filter's, e.g. its `operator: "!="`, where
  it took the default (`=`) ([#350](https://github.com/ottogroup/koality/issues/350))
- **BREAKING**: a `MatchRateCheck`'s `filters_left` and `filters_right` are validated as `filters` are: a filter needs
  a column and (but for `operator` or an identifier) a value, and each table one date and one identifier filter at
  most (its own replace the shared ones of their names). A date filter there without a value filtered the table to
  `IS NULL`, and one with only a value (overriding a shared filter) was dropped without a word; a config with a second
  date filter in `filters_left` loaded, and now fails ([#348](https://github.com/ottogroup/koality/issues/348))
- **BREAKING**: two check bundles can't share a name, as reports, alerts, messages and `-o check_bundles.<name>`
  overwrites refer to a bundle by its name; in a JUnit report, two bundles of one name merged into one test suite
  ([#213](https://github.com/ottogroup/koality/issues/213))
- **BREAKING**: a configuration with two checks that measure different values as the same metric of the same table,
  column and identifier (e.g. two `RangeRatioCheck`s of a column with different ranges, or two checks with different
  filters) is rejected, as their rows in `result_table` and `adaptive_thresholds`' history couldn't be told apart; give
  one a `metric_name`. Checks measuring the same value (e.g. once `monitor_only`) may still share it
  ([#240](https://github.com/ottogroup/koality/issues/240))
- **BREAKING**: `IqrOutlierCheck` requires `min_history`, the values (not NULL) the days before need at least: with
  fewer, the check is an `ERROR` saying so, as it already was without any (with `monitor_only`, it records the value
  with open thresholds). Quartiles of a single value (or a few) failed any other value: after one day of 10, a day of
  11 failed. An existing config fails validation until it sets `min_history`, e.g. 7 for daily data
  ([#268](https://github.com/ottogroup/koality/issues/268))
- The `log_path` file starts with a header line: the time (UTC), the configuration's name and the run's result
  (`PASS`, `FAIL` or `ERROR`, with the counts), and every line ends with a newline
  ([#301](https://github.com/ottogroup/koality/issues/301))
- The config takes the numbers of `RollingValuesInSetCheck`, `RelCountChangeCheck`, `IqrOutlierCheck` and `DriftCheck`
  as the checks do, and so does `docs/schema.json`:
  - A boolean as a number of days (`rolling_days`, `interval_days`, `reference_days`) or `bins` is an error; `true`
    was 1 day. A string such as `"7"` (as `--overwrites` sets it) is still the number
    ([#251](https://github.com/ottogroup/koality/issues/251))
  - `iqr_factor` must be a finite number of at least 1.5; the config took any positive number or infinity, which the
    check then rejected ([#203](https://github.com/ottogroup/koality/issues/203),
    [#253](https://github.com/ottogroup/koality/issues/253))
  - `bins` can be at most 1000, in the config and in code; each bin adds a quantile to the query
    ([#254](https://github.com/ottogroup/koality/issues/254))
- A boolean where the config expects any other number is an error too: the thresholds, `quantile`, `min_value` and
  `max_value`, `diagnostics.sample_size` and `adaptive_thresholds`' `window_days`, `factor` and `min_history`. E.g.
  `upper_threshold: true` was a threshold of 1 ([#256](https://github.com/ottogroup/koality/issues/256))
- A check created in code rejects a boolean threshold, `QuantileCheck` `quantile` or `RangeRatioCheck` bound with a
  `KoalityError`, as the config does; `quantile=True` measured the maximum, and `min_value=False` went into the SQL.
  A threshold or `quantile` that isn't a number (e.g. `None` or `"5"`) is a `KoalityError` too, not a `TypeError`
  once the check runs ([#258](https://github.com/ottogroup/koality/issues/258))
- A NaN `lower_threshold` or `upper_threshold`, which no value passes, is an error in the config and in code; the check
  failed on every run ([#260](https://github.com/ottogroup/koality/issues/260))
- A NaN `min_value` or `max_value` of a `RangeRatioCheck` is an error in the config and in code, also as the text
  `nan` (YAML's plain `nan`; or `+nan`, `-nan`, `nan()`), which DuckDB casts to NaN for a numeric column. DuckDB
  orders NaN above every number, so only NaN values were `>=` it (the ratio was their share, mostly 0), and every value
  `<=` it, so the bound did nothing ([#263](https://github.com/ottogroup/koality/issues/263))
- The API reference shows every check's full signature, inherited parameters included, and each check documents
  only its own parameters, linking to `ColumnTransformationCheck` and `CheckOptions` (which now documents the
  shared options) for the rest. The docs enable Zensical's default features (e.g. copy buttons on code blocks,
  instant navigation, back-to-top), a light/dark mode toggle, and `griffe-pydantic` for the config models' fields
  ([#156](https://github.com/ottogroup/koality/issues/156))
- `koality validate` loads the configuration as `koality run` does: it accepts `-o` overwrites and `-dsv` variables
  (or `DATABASE_SETUP_VARIABLES`), and reports an undefined `${VAR_NAME}` in `database_setup`. It now exits with `2`
  (was `1`) for an invalid configuration, matching `koality run`
  ([#110](https://github.com/ottogroup/koality/issues/110))
- **BREAKING**: Require `duckdb>=2.0.1,<3` (was `>=1.4.2,<2`). DuckDB 2.0 ships stable-ABI (`abi3`) wheels, so
  koality installs on Python 3.15 without building DuckDB from source; 2.0.1 also contains a security fix for remote
  path traversal.
  Relation `fetchone()` calls, removed in DuckDB 2.0, were replaced
  ([#103](https://github.com/ottogroup/koality/issues/103))
- Raise minimum versions that did not work: `click>=8.2.0` (8.1.x exits 0 instead of 2 when called without a
  command), `pydantic>=2.14.0` (first release whose `pydantic-core` has Python 3.15 wheels) and `pyyaml>=6.0.1`
  (6.0 cannot be installed on Python 3.12). CI now tests the lowest allowed runtime dependencies on Python 3.12
  and 3.15.
- **BREAKING**: Table names follow SQL rules ([#97](https://github.com/ottogroup/koality/issues/97)). These can break
  configs that relied on the old lookup:
  - Dots in `table` always separate name parts, also without a `database_accessor`; double-quote a name that
    contains a dot, e.g. `table: '"my.orders"'`. Names with more than three parts are rejected.
  - With a non-BigQuery `database_accessor`, a name without a catalog is read from the accessor's database, and a
    name without a schema from its default schema, regardless of `USE` or `SET search_path` in `database_setup`.
    Write `schema.table` or `catalog.schema.table` to read elsewhere.
- **BREAKING**: `koality run` now exits with `1` if a check fails and `2` if a check errors or the configuration or
  database setup is invalid (previously `0`, or a traceback with `1`). Monitor-only checks never fail a run because of
  their thresholds; missing data and errors still count, as in `CheckExecutor.check_failed`. The new
  `CheckExecutor.check_errored` tells errors apart. Pass `--exit-zero` to keep exiting with `0` on failed or
  errored checks. An interrupted run exits with `130`; an empty config file is reported as a validation error
  ([#98](https://github.com/ottogroup/koality/issues/98))
- **BREAKING**: Unknown configuration keys are now rejected instead of silently ignored, with the location and check
  type in the error (e.g. `check_bundles.0.checks.0.CountCheck.uper_threshold`). This applies to checks, filters,
  bundles and the root. A typo in `defaults` or a bundle's `defaults` is reported once where it is written, with a "did
  you mean" hint. A default applies to the checks whose type has that argument (e.g. `table` is not applied to
  `MatchRateCheck`), and must apply to at least one of them (`join_columns` in a bundle of `CountCheck`s is an error).
  Run-level settings (`result_table`, `log_path`, `verbose`, ...) are only allowed in the top-level `defaults` and are
  no longer merged into checks, so `koality print` YAML output validates again. A filter value set directly on a check
  (`- shop_id: SHOP01`) was always ignored and is now an error; use `filters: {shop_id: SHOP01}`. `extra_info` and
  `date_info` can now be set in YAML ([#100](https://github.com/ottogroup/koality/issues/100))
- Adding a check now takes two steps: the check class in `koality.checks` and its config model in
  `koality.models.CHECK`; `executor.CHECK_MAP` is derived from the config models' check types. Simple column checks
  only set `transformation_name` and implement `transformation_statement`; the shared keyword options (`filters`,
  `identifier_format`, `identifier_placeholder`, `date_info`, `extra_info`, `monitor_only`) are typed as
  `CheckOptions`. Positional parameters of all concrete checks are unchanged. For code that subclasses checks
  directly: `ColumnTransformationCheck` takes `transformation_name` as a keyword (or class attribute) instead of the
  third positional argument and requires `check_column`; `models.CHECK_TYPE` and the unused
  `query_wrapped`/`bytes_billed` attributes are removed. A bundle's `defaults.check_type` must now be a concrete
  check type (`DataQualityCheck` and `ColumnTransformationCheck` are rejected)
  ([#104](https://github.com/ottogroup/koality/issues/104))
- New logo: a pixel-grid koala and wordmark as small SVGs (`docs/assets/logo/`), with a dark variant for the README
  header and the icon as docs logo and favicon. The 10 MB of PNG illustrations are removed
  ([#136](https://github.com/ottogroup/koality/issues/136))
- Backend-specific logic moved into `koality.backends`: a `Backend` reads source tables (`table_ref`, `query`,
  `format_filter_value`) and writes `result_table` (`write_results`) for one type of attached database.
  `DuckDBBackend` handles every database DuckDB attaches as a catalog, `BigQueryBackend` handles BigQuery;
  third-party backends can be added with `register_backend` or the `koality.backends` entry point group.
  `utils.execute_query` delegates to the backend; `utils.format_filter_value` takes a `literal` function instead
  of a `bigquery` flag (use `BigQueryBackend.format_filter_value` for BigQuery, which also escapes backslashes in
  `LIKE` patterns), `DataQualityCheck.assemble_where_statement` takes a `dialect` (a `utils.SqlDialect`, which
  backends are) instead of a `bigquery` flag, `bigquery_literal` moved to `koality.backends`, and
  `utils.is_bigquery` was removed
  ([#105](https://github.com/ottogroup/koality/issues/105))
- Date filters in the query that fetches the source data are written by the source's backend: `SqlDialect`
  (`koality.utils`, which `Backend` subclasses) gains `date_column` and `date_literal`, with DuckDB's
  `CAST(... AS DATE)` and `DATE '...'` as defaults. The date-range bounds now go through the backend's literal
  escaping instead of being interpolated as-is ([#140](https://github.com/ottogroup/koality/issues/140))
- The docs are built with [Zensical](https://zensical.org/) instead of MkDocs and Material for MkDocs, which is in
  maintenance mode, and use Zensical's modern look. `zensical.toml` replaces `mkdocs.yml`; the `docs` dependency
  group swaps `mkdocs`, `mkdocs-material` and `mike` for `zensical`. The API reference is read from `src/`, so
  building the docs no longer needs koality installed. `poe docs_serve` runs `zensical serve`, and the new
  `poe docs_build` runs a strict `zensical build`. The footer tells the two LinkedIn links apart (one.O's carries its
  logo) and links Otto Group one.O's website, which the introduction page now names too
  ([#149](https://github.com/ottogroup/koality/issues/149))

### Deprecated

- A check without thresholds (neither `lower_threshold` nor `upper_threshold`, from the check or the defaults) passes
  on every non-NULL value. `koality validate` (on stderr) and `koality run` (every `CheckExecutor`, as a logged
  warning) now warn about it, naming each such check by its bundle and index, and koality 2.0 will reject it. It
  doesn't apply to a check with `monitor_only: true` or `adaptive_thresholds`, nor to `IqrOutlierCheck`; the new
  `Config.thresholds_warning()` returns the warning ([#233](https://github.com/ottogroup/koality/issues/233))

### Removed

- The `pydantic-yaml` dependency, which koality itself never used. The docs loaded configs with its
  `parse_yaml_raw_as`; they now use `Config.from_yaml`, which reads YAML as `koality run` does. Code that imports
  `pydantic_yaml` needs to install it itself. CI checks for unused dependencies again
  ([#163](https://github.com/ottogroup/koality/issues/163))
- Versioned docs: https://ottogroup.github.io/koality/ shows the docs of the most recently published release, which
  the release workflow builds and deploys to GitHub Pages with GitHub's Pages actions instead of pushing versions to
  the `gh-pages` branch with `mike`. Links to the former versioned docs (`/latest/…`, `/v0.14.0/…`) redirect to the
  same page of the current docs ([#149](https://github.com/ottogroup/koality/issues/149))

### Fixed

- An interruption during a check's own queries (its query, a `FreshnessCheck`'s type lookup or a `DriftCheck`'s bins
  lookups) stops the run; it was that check's `ERROR` and the run went on. During its missing-data query, it's raised
  as it is, no longer as a `DatabaseError` ([#395](https://github.com/ottogroup/koality/issues/395))
- A backend's `DatabaseError` while fetching a `FreshnessCheck`'s latest value is that check's error, as DuckDB's is,
  unless its cause is a missing table; it stopped the run ([#396](https://github.com/ottogroup/koality/issues/396))
- An interrupted query (a `duckdb.InterruptException`, e.g. of `connection.interrupt()`, also one a backend raises a
  `DatabaseError` from) stops the run when it computes aggregates at the source, fetches a failed check's rows for its
  diagnostics, looks up a table's columns, or fetches or stages a FreshnessCheck's latest value, and stops
  `koality validate --connect`; it fell back to fetching rows, was the check's error or the table's problem, and the
  run went on ([#393](https://github.com/ottogroup/koality/issues/393))
- A `RollingValuesInSetCheck` whose window has no rows fails as missing data: its missing-data query read the whole
  table (or every row fetched for the table's checks) instead of its window, so next to a check with rows it reported
  a NULL value instead, unlike with `aggregate_at_source` ([#390](https://github.com/ottogroup/koality/issues/390))
- The diagnostics of a `DuplicateCheck` with `check_columns` or a `ConditionCheck` with `columns` show a column named
  `count` as `count_1`, whose values the rows' count overwrote
  ([#362](https://github.com/ottogroup/koality/issues/362))
- Two `CustomSqlCheck`s or `ConditionCheck`s that differ only in `columns` may share their metric: `columns` doesn't
  change the value, so they're no longer rejected as measuring another one
  ([#363](https://github.com/ottogroup/koality/issues/363))
- `NullRatioCheck`'s diagnostics name a struct field identifier as configured ("NULL rows per info.shop"), not by
  its flattened name, which may be another column's since [#225](https://github.com/ottogroup/koality/issues/225)
  ([#358](https://github.com/ottogroup/koality/issues/358))
- With a `database_accessor`, a struct field (`info.shop`) is fetched under a flattened name no other fetched column
  has (`info_shop_1` next to a column `info_shop`, also with all columns fetched, or another field flattened alike,
  `a.b_c` and `a_b.c`), compared unquoted and ignoring case, and checks read the name it got: a check silently read
  the other column's values. A real column keeps its name ([#225](https://github.com/ottogroup/koality/issues/225))
- A webhook's `error` alert of a run whose checks ran but whose results couldn't be written has the checks' records
  (its `checks` and `summary`), as the checks' alert does; it said 0 checks
  ([#354](https://github.com/ottogroup/koality/issues/354))
- A run whose `database_setup` fails sends the error's type to the alerts with `error` in their `on`, as a run
  that fails loading its checks' data does, and so does a run whose checks ran but whose `result_table` or `log_path`
  can't be written ("The run's checks ran, but writing their results failed: ..."): both sent none
  ([#216](https://github.com/ottogroup/koality/issues/216), [#217](https://github.com/ottogroup/koality/issues/217))
- `MatchRateCheck` with its identifier filter only in `filters_left` (or `filters_right`) reports that identifier,
  e.g. `shop_code=S1`, not `ALL`, so its results don't mix with other identifiers' in `result_table` and
  `adaptive_thresholds`' history. With `identifier_format: filter_name` or `column_name`, its identifier filters in
  `filters_left` and `filters_right` count as its identifier filter and must be named like the other checks' (a
  differently named one gave its result another identifier field than `result_table`'s, failing to persist it)
  ([#347](https://github.com/ottogroup/koality/issues/347))
- `MatchRateCheck` reports the left table's checked day (else the right table's) as the result's `DATE`, also from a
  date filter only in `filters_left`, e.g. as the right table is a dimension table without a date; it was the day of
  the run, or with `filters_left` overriding the shared date filter, the right table's day. Two such checks of
  different days no longer count as one metric measuring different values
  ([#201](https://github.com/ottogroup/koality/issues/201))
- A `-o` overwrite whose path can't be set is an error naming it, e.g. `-o defaults.identifier_format.x=1` (into a
  value that isn't a mapping), `-o check_bundles.b.0.filters.date.value.x=1` (past a filter's field) or
  `-o check_bundles.b.0=1` (no field); it was dropped without a word, so the run went on with the configuration's own
  value
  ([#344](https://github.com/ottogroup/koality/issues/344))
- `-o` overwrites of a configuration whose check bundles, checks, defaults or filters aren't mappings (e.g.
  `check_bundles: [orders]`) report the configuration's validation error; they crashed with an `AttributeError` or
  `TypeError` ([#342](https://github.com/ottogroup/koality/issues/342))
- BigQuery: a read whose job failed transiently ("Retrying may solve the problem", a rate limit) runs again, up to
  twice, after 1 and 2 seconds; such a flake failed the run (exit code 2). A read now runs to completion into a DuckDB
  TEMP table (`koality_bigquery_result`, replaced by the next read), so its job runs once, not again when its result is
  used. A write (e.g. the `INSERT` of results) isn't retried: it may have taken effect, and would then be written twice
  ([#222](https://github.com/ottogroup/koality/issues/222))
- `koality init --table` reads the table's column types from the source's metadata (`Backend.column_types`, e.g.
  BigQuery's `INFORMATION_SCHEMA`), not with a `SELECT * ... LIMIT 0`, which BigQuery bills as a scan of the whole
  table (if the metadata can't be read, e.g. without access to the dataset's, from that query as before); a
  `DATETIME` column (BigQuery's) is taken as a date column too, and type names in any case
  ([#191](https://github.com/ottogroup/koality/issues/191))
- BigQuery: results are inserted into `result_table` first, and the table is created only if BigQuery doesn't find
  it: every run sent `CREATE TABLE IF NOT EXISTS` first, a DDL statement that may need permission to create tables in
  the dataset (and which the BigQuery emulator rejects for an existing table)
  ([#331](https://github.com/ottogroup/koality/issues/331))
- `result_table` in a DuckDB-attached database (e.g. Postgres) is created only if it doesn't exist: every run sent
  `CREATE TABLE IF NOT EXISTS`, which Postgres refuses without `CREATE` on the schema even for an existing table, so a
  user with only `INSERT` on it couldn't write results ([#187](https://github.com/ottogroup/koality/issues/187))
- `koality explain` shows `RelCountChangeCheck`'s and `IqrOutlierCheck`'s data check queries with `WHERE` on its own
  line and each condition below it, as the other checks' ([#197](https://github.com/ottogroup/koality/issues/197))
- A `FreshnessCheck` on a column that isn't a date or timestamp (e.g. an INTEGER), or with a `database_accessor` on a
  misspelled column, is an `ERROR` of its own, with or without a `database_accessor`; it stopped the run, so no other
  check had a result. A missing table still stops it ([#327](https://github.com/ottogroup/koality/issues/327))
- `FreshnessCheck` without a `database_accessor` computes its latest value once per run (checks of the same latest
  value share it), as with one: its data-exists query, its type lookup and its own query each scanned the table's
  history up to the checked day ([#223](https://github.com/ottogroup/koality/issues/223))
- `koality print` writes a `value_set` as a sorted list, the same each run, in YAML and JSON: it was in the set's
  order, which changes with Python's hash seed, and in YAML a `!!set`, which the JSON Schema rejects
  ([#204](https://github.com/ottogroup/koality/issues/204))
- `CheckExecutor.check_failed` and `check_errored` are `True` after a `run()` that raised before its checks had
  results (e.g. data couldn't be loaded); they used to read `False`, as after a clean run
  ([#322](https://github.com/ottogroup/koality/issues/322))
- A `CheckExecutor` that runs again starts afresh: its second `run()` added its checks to the first run's, so they
  counted twice (also in the `log_path` file), the report raised, alerts weren't sent, adaptive thresholds took the
  checks for ones sharing a history, and missing data was the first run's; a run's checks are its config's, so checks
  appended to `executor.checks` before `run()` aren't run ([#212](https://github.com/ottogroup/koality/issues/212))
- BigQuery: a table written with quoted parts (`` `sales`.orders ``, `"sales".orders`) or spaces around its dots is put
  in backticks part by part, and a name with a quoted part holding dots (`` `project.sales.orders` ``) is read as
  BigQuery reads it; the reference was `` ``sales`.orders` ``, and looking up its columns rejected backticks
  ([#319](https://github.com/ottogroup/koality/issues/319))
- A struct field column written with backtick-quoted parts (`` `meta`.shop ``) or spaces around its dots
  (`"meta" . shop`), both of which DuckDB reads, is fetched under a valid flat name (`"meta_shop"`); it was
  `` `meta`_shop `` or `"meta" _ shop`, which made the fetch query fail; on BigQuery, each of its parts is put in
  backticks ([#296](https://github.com/ottogroup/koality/issues/296))
- `IqrOutlierCheck` with several rows on the checked day compares the most extreme one (the largest for `how: upper`,
  the smallest for `lower`, the farthest from the middle of the quartiles for `both`), so an outlier in any row fails
  it; only the first row returned was compared, which one depending on the rows' order
  ([#195](https://github.com/ottogroup/koality/issues/195))
- `CheckExecutor.log_path` changed after creating the executor is where its run writes the log file, also a run
  error, or nowhere for `None`; the block went to `defaults.log_path`, or a file named `None` without one
  ([#309](https://github.com/ottogroup/koality/issues/309))
- A check, filter, date or identifier column named like a DuckDB reserved keyword (e.g. `order`, `group`, `select`,
  `left`, also as a struct field's part, `info.group`) is quoted wherever koality writes DuckDB SQL (the checks, their
  diagnostics, and the fetch query of DuckDB-attached sources), as `koality.utils.quote_reserved` and the new
  `SqlDialect.column` do; it made the query fail. Other names stay as written
  ([#207](https://github.com/ottogroup/koality/issues/207))
- `koality init --table` proposes checks of columns named like a DuckDB reserved keyword, and takes one as the date
  column; it left them out ([#306](https://github.com/ottogroup/koality/issues/306))
- BigQuery: a check, filter, date or identifier column named like a BigQuery reserved keyword (e.g. `order`, `group`,
  `hash`, `lookup`, also a struct field's part) is in backticks in the queries sent to BigQuery, as
  `BigQueryBackend.column` writes it; it made the fetch query fail
  ([#305](https://github.com/ottogroup/koality/issues/305))
- BigQuery: a column quoted as in DuckDB (`"order"`, `info."group"`) is put in backticks in the queries sent to
  BigQuery, which read it as a string: a check silently measured a constant, or the query failed; a column named
  twice in a table's checks and filters, quoted and not or in other case (`x.y` and `"x".y`), is fetched once
  ([#313](https://github.com/ottogroup/koality/issues/313))
- A run that stops with an error before its checks had results (e.g. `database_setup` fails) writes so to
  `log_path` (the error's type only), instead of leaving an earlier run's failures there
  ([#301](https://github.com/ottogroup/koality/issues/301))
- `koality run` interrupted while loading data (DuckDB's interruption, wrapped) exits with 130, as the `log_path`
  file reports it, instead of 2 ([#301](https://github.com/ottogroup/koality/issues/301))
- A run without failed or errored checks removes a `log_path` file left by an earlier run, which reported that run's
  failures as the latest's, also when persisting the results to `result_table` fails; the file now exists exactly
  when the latest run that ran its checks had failures
  ([#198](https://github.com/ottogroup/koality/issues/198))
- `MatchRateCheck` joins on a struct field (e.g. `meta.shop`) or a quoted name with a dot (`"my.id"`) of the left
  table also in DuckDB itself, where it joined on the name's last part, which the left table doesn't have; its query
  selects the right table's join columns as `koality_join_<n>`, and its match count reads `righty.in_right_table`, so
  a left table with an `in_right_table` column no longer makes it ambiguous. A join column is a column or struct
  field: one prefixed with its table's name (`orders.shop`), which happened to work in DuckDB itself, isn't
  ([#293](https://github.com/ottogroup/koality/issues/293))
- A check column with a quoted last part (e.g. `meta."x"`, or `"my.amount"`) gives a metric name without the quotes,
  with characters other than letters, digits and underscores as underscores and a leading underscore before a digit
  (`x_null_ratio`, `my_amount_sum`, `_1st_sum`); its
  quotes made the check's query fail (`"x"_null_ratio`) ([#294](https://github.com/ottogroup/koality/issues/294))
- With a `database_accessor`, a quoted struct field column (e.g. `"meta".d`) is fetched as a quoted flat name
  (`"meta_d"`), and the checks read it so; it was flattened to `"meta"_d`, which isn't SQL. The new
  `koality.utils.flat_column` names fetched struct fields for the fetch query and the checks alike
  ([#291](https://github.com/ottogroup/koality/issues/291))
- `RelCountChangeCheck`, `IqrOutlierCheck` and `RollingValuesInSetCheck` read a struct field date column (e.g.
  `meta.d`) flattened when its rows are fetched (`database_accessor`), as the other checks do; the run stopped with a
  data check error. `IqrOutlierCheck` also reads a struct field check column or filter (also a quoted one) in DuckDB
  itself, and there an identifier filter without a value no longer needs its column in the table: its query names
  the day and the value `koality_day` and `koality_value`, and applies the filters once, in its `base`
  ([#229](https://github.com/ottogroup/koality/issues/229))
- A ratio check's diagnostics explain the threshold its value crossed: above its `upper_threshold`, a
  `ValuesInSetCheck` / `RollingValuesInSetCheck`, `RegexMatchCheck` or `RangeRatioCheck` lists the values in the set,
  matching the pattern or in the range (not the others, which are fine); below its `lower_threshold`, a
  `NullRatioCheck` lists the non-NULL rows per identifier, and a `DuplicateCheck` lists none. A failed check's
  `crossed` says which threshold ([#206](https://github.com/ottogroup/koality/issues/206))
- Missing data messages (`No data in <table> on <date> for: ...`) with a colon in the table or date (e.g. a
  timestamp) are grouped by table and date like the others, instead of being garbled; one without identifiers is
  kept instead of dropped ([#287](https://github.com/ottogroup/koality/issues/287))
- A missing table found by a check's query (`table_exists`, e.g. a `SchemaCheck`'s) is in the failure messages: it's
  logged and written to `log_path` with the other failures, as `Table <table> not found for: <identifiers>`, grouped
  by table like missing data ([#211](https://github.com/ottogroup/koality/issues/211))
- A check's query error is a missing table (`table_exists`) only by its type: DuckDB's catalog error for a table (also
  of a missing schema or attached database), or the bigquery extension's "Not found: Table/Dataset". An error that
  merely contains "not found" or "does not exist", e.g. a failed cast of the text 'not found', or a missing function, is
  the check's `ERROR`. `DataQualityCheck._check` returns DuckDB's exception instead of its text, so an override calling
  `super()._check()` gets the exception (it may still return text, which is never a missing table)
  ([#226](https://github.com/ottogroup/koality/issues/226))
- An unknown `check_type` in the global `defaults` (e.g. `CountChek`) is a config error, as in a bundle's
  `defaults`; it was accepted while every check set its own. `koality print` shows the global `check_type` too
  (`null` when unset), and the JSON Schema allows `null` there ([#193](https://github.com/ottogroup/koality/issues/193))
- A `DriftCheck` with `bins` on a column without quantiles (e.g. `VARCHAR` or `BOOLEAN`) is an `ERROR` saying the
  column needs to be numeric, a date or a time, and its type, instead of DuckDB's long binder error
  ([#231](https://github.com/ottogroup/koality/issues/231))
- A `lower_threshold` of `inf` or an `upper_threshold` of `-inf` (once merged with the defaults and `--overwrites`)
  is a config error, and a `KoalityError` when a check is created in code: only an infinite value passed, so the
  check failed on every run ([#273](https://github.com/ottogroup/koality/issues/273))
- A `lower_threshold` above the `upper_threshold` (once merged with the defaults and `--overwrites`) is a config
  error, and a `KoalityError` when a check is created in code: no value could pass, so the check failed on every run
  (a `monitor_only` one too, as with a NaN threshold).
  Adaptive thresholds never invert them: thresholds from a history outside the configured ones are not applied
  ([#261](https://github.com/ottogroup/koality/issues/261))
- A check that errors although its query ran (e.g. its value isn't a number, or an `IqrOutlierCheck` has no
  interquartile range) says `Metric <name> errored: ...`, and its diagnostics `The check errored`, instead of
  `query errored with ...` and `The check's query failed`; a check (e.g. an extension's) raises the new
  `koality.exceptions.CheckError` from its `_check` for this. Such an error is no longer taken for a missing table
  if its message says "not found" or "does not exist" (e.g. a `MaxCheck` of a text column whose maximum is
  `'not found'` was a failed `table_exists`) ([#269](https://github.com/ottogroup/koality/issues/269))
- `IqrOutlierCheck` computes its quartiles in double precision (`DOUBLE`), not as 32-bit `FLOAT`: a value such as
  100000001 was rounded to 100000000, so the same value on the checked day failed, and one above about 3.4e38 made
  the query fail ([#267](https://github.com/ottogroup/koality/issues/267))
- An `IqrOutlierCheck` without an interquartile range from the days before is an `ERROR` saying so (with
  `monitor_only`, it records the day's value with open thresholds): without values in those days (e.g. a new
  table), the run stopped with a `TypeError` ([#199](https://github.com/ottogroup/koality/issues/199)), and with NaN
  or infinite ones, its thresholds were NaN and it failed on every run, or infinite and it passed on every run
  ([#264](https://github.com/ottogroup/koality/issues/264))
- A `DriftCheck` created in code rejects `bins` that aren't a whole number of at least 2 (2.5 crashed when its query was
  built), and an `IqrOutlierCheck` an `iqr_factor` that isn't a finite number of at least 1.5 (NaN and infinity passed,
  `"1.5"` raised a `TypeError`), with a `KoalityError`
  ([#250](https://github.com/ottogroup/koality/issues/250))
- An `IqrOutlierCheck` or `DriftCheck` created in code rejects an `interval_days` or `reference_days` that isn't a whole
  number of at least 1 with a `KoalityError`; 1.5 and `True` were taken as 1, and `"7"` raised a `TypeError`. A whole
  float such as `7.0` is the int
  ([#246](https://github.com/ottogroup/koality/issues/246))
- A `RelCountChangeCheck` created in code rejects a `rolling_days` that isn't a whole number of at least 1 with a
  `KoalityError`, as the config does; 0 made its value NULL and a negative one reversed its window. Both rolling
  checks accept a whole float such as `7.0` as the int
  ([#243](https://github.com/ottogroup/koality/issues/243))
- With a `database_accessor`, each check gets its own rows: the fetch ORs each check's filters (ANDed, with a rolling
  window's days instead of its day) instead of ANDing all date conditions with all other filters, which dropped the
  rows of a check without another check's filter (e.g. a count of all shops next to one of shop A) or without its
  date filter ([#228](https://github.com/ottogroup/koality/issues/228))
- A check whose value isn't a number (e.g. a `MaxCheck`, `MinCheck` or `QuantileCheck` on a date column) is that
  check's `ERROR`; the run stopped with a `TypeError` ([#200](https://github.com/ottogroup/koality/issues/200))
- A check whose query fails only while its rows are read (e.g. a failed cast, or a scalar subquery with more than
  one row) is that check's `ERROR`; the run stopped with the exception
  ([#122](https://github.com/ottogroup/koality/issues/122))
- The generated SQL of a `value_set` (and of a filter's set of values) lists the values sorted, so the query is the same
  in every run; their order changed with Python's hash seed ([#196](https://github.com/ottogroup/koality/issues/196))
- `--help` has no lines of only spaces (Click padded the empty line before an option's example), and Click's
  extras for an option, such as `[default: …]` or a number range, are shown before its example instead of on
  the example's line ([#171](https://github.com/ottogroup/koality/issues/171))
- The `Tests` and `Coverage` workflows skip the live BigQuery tests when the repository's secrets aren't
  available, e.g. for a pull request from a fork or by Dependabot, instead of failing to authenticate
  ([#167](https://github.com/ottogroup/koality/issues/167))
- The SQL that `koality explain` and the verbose log (`koality run -v`) show is indented by clause and bracket
  depth (`koality.utils.format_sql`), instead of the uneven indentation of the fragments it's assembled from. The
  SQL that runs is unchanged ([#165](https://github.com/ottogroup/koality/issues/165))
- `koality print` reports a configuration that is invalid, isn't valid YAML, can't be read or decoded, or uses an
  undefined variable as an error message, like the other commands, and exits with `2` (was `1`, or a traceback);
  an unexpected error also exits with `2`. A date that doesn't exist (e.g. `2023-02-30`) is reported as an invalid
  configuration by `print` and `setup` too, instead of a traceback
  ([#178](https://github.com/ottogroup/koality/issues/178))
- **BREAKING**: A boolean filter value (`true`/`false`, also in `IN` lists) stays a boolean and is written
  `TRUE`/`FALSE`, as `value_set` already was. Before, a config's `true` became `1`, which BigQuery can't compare
  with a `BOOL` column ("No matching signature for operator ="), and a boolean passed to a check directly was
  compared as the text `'True'`. BigQuery can't compare `TRUE` with an `INT64` or `STRING` column either: for a
  column of `1`/`0`, write `1`/`0`. An identifier filter's `true` names results `column=True` instead of
  `column=1` ([#179](https://github.com/ottogroup/koality/issues/179))
- **BREAKING**: Configurations are read with YAML 1.2's booleans and numbers: an unquoted `yes`, `no`, `on` or
  `off` (any case, e.g. the country code `NO`) stays text instead of becoming a boolean, `12:30` stays text instead
  of the base-60 number 750, and `010` is 10 instead of the octal 8. Only `true` and `false` are booleans: write
  them for a boolean setting such as `monitor_only` or `distinct`, and for a boolean filter value or `value_set`
  (DuckDB can't compare a boolean column with the text `on` or `off`).
  Numbers also change: `1e5` is the number 100000.0 instead of text (quote a code such as `'1E5'`), `0o17` is 15,
  and `1_000`, `1_000.5`, `0b101` and `-0x1F` are text instead of numbers. `Config.from_yaml` and
  `koality.models.load_yaml` read YAML this way, and `koality print` quotes text these would read as another type
  ([#173](https://github.com/ottogroup/koality/issues/173))
- The release workflow deploys a release's docs only once its version is on PyPI (waiting up to 10 minutes),
  and not for a release older than the newest one, e.g. a backport, which would replace the newer docs
  ([#164](https://github.com/ottogroup/koality/issues/164))
- `--help` shows each usage example, and each option's example, on one line, so a long example command is no
  longer split (sometimes mid-word) and can be copied; exit codes and other indented items are wrapped without a
  run of spaces inside ([#162](https://github.com/ottogroup/koality/issues/162))
- A check without `check_column` (on the check or in the defaults) is a config error. Before, every check type
  passed validation and then crashed with a `TypeError` when the checks were created
  ([#161](https://github.com/ottogroup/koality/issues/161))
- `RelCountChangeCheck` with `check_column: "*"`, as the configuration docs show it, compares row counts per
  day (named `row_count_change`); it built invalid SQL before. A column still counts its distinct values.
  `check_column: "*"` on any other check type, which built invalid SQL too, is now a config error
  ([#161](https://github.com/ottogroup/koality/issues/161))
- The check classes' docstring examples pass an empty `database_accessor` with plain table names, for tables in
  DuckDB itself, instead of a dataset path such as `"my-gcp-project.SHOP01"` that no run accepts as an accessor
  ([#158](https://github.com/ottogroup/koality/issues/158))
- The API reference's Backends page has a heading per module (`koality.backends`, `base`, `duckdb_catalog`,
  `bigquery`), and no reference page lists its module in the table of contents without a visible heading
- The examples in the API reference (the check classes, `FilterConfig`, `get_filters`, `assemble_where_statement`,
  the `utils` doctests and the CLI module and commands) render as code blocks instead of running together into one
  paragraph. Ruff now formats the Python examples in docstrings (`docstring-code-format`), and `poe test` runs the
  `>>>` examples as doctests ([#152](https://github.com/ottogroup/koality/issues/152))
- An `IN` / `NOT IN` filter with a list value no longer crashes the executor when `database_accessor` is set
  (`TypeError: unhashable type: 'list'`), found by the new backend contract suite
  ([#106](https://github.com/ottogroup/koality/issues/106))
- A shorthand filter value on a check (`filters: {shop_id: SHOP01}`) no longer leaks into its sibling checks, which
  previously all ran with the last check's value when the filter came from `defaults` or bundle `defaults`
- Running checks no longer overwrites source tables: fetched data is now staged in a dedicated in-memory
  `koality_stage_<id>` catalog instead of the session's default catalog (e.g. after `USE <accessor>` or with
  `database_accessor: memory`). Each run uses its own staging catalog, which is detached afterwards
  ([#96](https://github.com/ottogroup/koality/issues/96))
- Checks now read source tables from the attached `database_accessor` database for non-BigQuery providers
  (e.g. an attached DuckDB file). Previously the table was looked up in the session's default catalog, so the
  documented `ATTACH ... AS warehouse` setup failed, and `table: warehouse.orders` was quoted as one identifier
  ([#97](https://github.com/ottogroup/koality/issues/97))
- Checks that reuse a cached missing-data result now get status `FAIL` instead of staying `NOT_EXECUTED`
  ([#98](https://github.com/ottogroup/koality/issues/98))
- A misspelled `check_column` now makes the check error instead of failing it as a missing table (`table_exists`)
  ([#98](https://github.com/ottogroup/koality/issues/98))
- The data-existence cache no longer reuses a check-specific result (e.g. `IqrOutlierCheck`'s "no non-NULL
  values") for other checks on the same data, which marked them as failed
  ([#98](https://github.com/ottogroup/koality/issues/98))
- `result_table` is now persisted outside BigQuery as well ([#99](https://github.com/ottogroup/koality/issues/99)):
  without a `database_accessor`, results were silently not written; with a non-BigQuery accessor, writing failed
  because infinite thresholds were cast to `NUMERIC`, and the table ignored the accessor. The table is now resolved
  like a check's `table`, uses `DOUBLE` for values and thresholds (`±inf` for open thresholds), and all rows are
  inserted in one statement with bound parameters. Tested with DuckDB databases. koality warns if the results land
  in an in-memory database it created and would be lost at exit. Configs that set `result_table` without a
  `database_accessor` now write results, so a run can fail if that table cannot be written; an invalid
  `result_table` is rejected before checks run. The result dictionaries returned by `CheckExecutor()` no longer
  get an `INSERT_TIMESTAMP` key when results are persisted.
- Persisting `result_table` to BigQuery failed for every result with a value: the table declared `VALUE` as
  `STRING` but numbers were inserted, and values were not escaped (e.g. `O'Brien`). `VALUE` is now `FLOAT64`,
  values are written as escaped BigQuery literals (`bigquery_literal()` replaces `format_threshold()`), and column
  names are quoted. A BigQuery result table created by an earlier version has `VALUE STRING`; alter or recreate it
  ([#99](https://github.com/ottogroup/koality/issues/99))
- With `identifier_format: filter_name` or `column_name`, an identifier named like a fixed result field (e.g. a
  filter named `date`) is now rejected; it silently overwrote that field in the results
  ([#99](https://github.com/ottogroup/koality/issues/99))
- Values in generated SQL are now escaped: a quote in a filter value, `value_set` entry, `regex_to_match` or table
  name (e.g. `O'Brien`) broke the check queries. DuckDB queries double quotes (`sql_literal()`); filters in fetch
  queries sent to BigQuery use BigQuery's backslash escaping, and backslashes in `LIKE` patterns are kept literal
  there as in DuckDB, so both select the same rows. A value containing `$bq$` no longer breaks the dollar-quoted
  BigQuery query. `RelCountChangeCheck` also corrupted filter values containing the word `WHERE`;
  `IqrOutlierCheck` failed with a naming-only identifier filter; a single-string `value_set` such as `"O'Brien"`
  passed to a check in Python raised `SyntaxError`. Configs that doubled quotes by hand as a workaround (e.g.
  `O''Brien`) now match two quotes and must be changed back to a single one
  ([#101](https://github.com/ottogroup/koality/issues/101))

### Security

- A configuration's validation errors no longer repeat their input (pydantic's `input_value`), which could hold an
  alert's webhook URL, a secret: e.g. an unknown key in the `defaults` repeated the whole `defaults`, alerts included,
  and an invalid alert URL was repeated as is, since pydantic ignores `AlertConfig`'s `hide_input_in_errors` within a
  `Config`. The errors still name the option and what's wrong ([#279](https://github.com/ottogroup/koality/issues/279))
- `koality print` no longer shows values passed as `database_setup` variables (e.g. access tokens): it prints
  `database_setup` as written, with `${VAR_NAME}` placeholders. Use `--show-secrets` to see the substituted SQL.
  `koality run` masks variable values as `***` in error messages, which may repeat a failing `database_setup`
  ([#102](https://github.com/ottogroup/koality/issues/102))

## [0.14.0] - 2026-11-12

### Added

- Support Python 3.15: add the trove classifier and run the test suite against 3.15 in CI.

### Changed

- Small patching 2026/11: raise the `uv_build` upper bound to `<0.14.0`, refresh `uv.lock` within current majors and
  bump `astral-sh/setup-uv` to `v10.3.3`.
- Declare the license as an SPDX expression (`license = "MIT"` and `license-files`) per PEP 639 and drop the deprecated
  license classifier, which silences the build warning.
- CI: run the macOS and Windows test legs, and the type, lint, checks, coverage and release workflows, on Python 3.15.

### Fixed

- Resolve type errors reported by `ty` 0.0.101 in the config models: split shared check defaults into `_CheckDefaults`,
  share fields of the values-in-set checks via `_BaseValuesInSetCheck`, declare `check_type` on `RelCountChangeCheck`
  and `IqrOutlierCheck`, and mark `persist_results` as a property.

## [0.13.3] - 2026-08-12

### Fixed

- Correct BigQuery setup examples in the README and docs: `bigquery` is a DuckDB community extension, so installing it
  requires `INSTALL bigquery FROM community;` instead of `INSTALL bigquery;`, which 404s against the core extension
  repository.

## [0.13.2] - 2026-07-23

### Added

- Add `filters_left` and `filters_right` to `MatchRateCheck` YAML config

## [0.13.1] - 2026-06-29

### Added

- Add `--verbose`/`-v` CLI flag and `verbose` YAML default to log the SQL queries executed by each check.

## [0.13.0] - 2026-03-18

### Fixed

- Add optional `options` field to `DatabaseProvider` to handle the extra column returned by `duckdb_databases()` in
  DuckDB >= 1.5.0, preventing an unexpected keyword argument error in `identify_database_provider`.

## [0.12.0] - 2026-02-03

### Fixed

- Improve nested/dotted column handling: when data is loaded from external sources via database accessors, nested 
  columns (e.g., `value.shopId`) are now aliased with underscores (`value_shopId`) for consistent querying. Native 
  DuckDB struct columns continue to use dot notation. This ensures proper handling in WHERE clauses, JOIN conditions, 
  and SELECT statements across all check types.
- Consolidate date-type filters to be ORed together (instead of ANDed) when fetching data into memory, allowing multiple
  date conditions to apply correctly.

## [0.11.2] - 2026-01-23

### Fixed

- Add `identifier_placeholder` parameter to all missing relevant check functions and forward to constructors

## [0.11.1] - 2026-01-22

### Fixed

- Ensure all check classes accept and forward `identifier_placeholder` so naming-only identifier filters use the
  configured placeholder for result naming and logging. Add unit tests covering the behavior.


## [0.11.0] - 2026-01-22

### Fixed

- Ensure data loaded into DuckDB memory respects all configured filters and rolling windows (e.g., `RelCountChangeCheck`
  now applies date-range and identifier filters when fetching data into memory). Added `__date_range__` handling in the
  executor and a new integration test covering the rolling-window fetch behavior.
- Support filters referencing nested JSON fields (e.g., `value.shopId`) when data is flattened in-memory by using the
  last dot-separated segment for WHERE and SELECT operations while preserving the original nested `COLUMN` value in
  results and persisted rows.

## [0.10.0] - 2026-01-20

### Added

- Allow setting `monitor_only` on check bundles and on individual checks
- Map provider/table-not-found errors to a unified `table_exists` metric
- Support identifier-type filters without explicit column/value for naming; add `identifier_format` option
  (`identifier`, `filter_name`, `column_name`) to control the result identifier column
- Treat identifier filters with missing/null `value` as a configurable placeholder for logging and naming (defaults to
  `ALL`)
- Add `identifier_placeholder` option to configure the placeholder value used when identifier filters lack a value;
  defaults to `ALL` and is applied to the result IDENTIFIER column and logging for clearer partition naming.

### Fixed

- Quote table identifiers in bulk SELECTs when loading data into DuckDB memory to avoid BigQuery binder errors for
  identifiers that look like project IDs (e.g., `EC0601`). Added an integration test covering the quoting behavior.
- Ensure MatchRateCheck only requires the check column from the left table; the right table now only contributes join
  and filter columns to avoid unnecessary column selection and errors.

## [0.9.0] - 2026-01-16

### Changed

- Refactor executor to bulk load data into DuckDB memory and run checks from there
- Update ValuesInSetCheck config to require value_set as a set of str, bool, or int
- Refactor IqrOutlierCheck to consistently exclude date filters from WHERE clauses and data requirements

### Fixed

- Fix data_exists query in MatchRate check and improve error handling for empty tables
- Improve filter handling in SQL assembly and enforce identifier filter presence in check validation

## [0.8.0] - 2026-01-15

### Fixed

- **IqrOutlierCheck**: Prevent `TypeError` when `IqrOutlierCheck` is initialized with unexpected `lower_threshold` or 
  `upper_threshold` arguments by filtering them in the executor.

## [0.7.0] - 2026-01-08

### Fixed

- Fix query wrapping
- Fix date column type casting in SQL queries to handle TIMESTAMP values correctly
- Fix format_threshold to cast infinity values in query

## [0.6.0] - 2026-01-07

### Added

- Add format_threshold utility to handle SQL threshold values and update executor to use it

### Changed

- Refactor threshold handling to use math.inf for infinite values and add tests for YAML parsing of infinite thresholds

## [0.5.0] - 2026-01-06

### Added

- Add progress bar for check execution
- **Data existence check caching**: Implement caching mechanism in `CheckExecutor` to eliminate redundant data existence
  queries when multiple checks operate on the same dataset (same table, date, and filters). The cache is automatically
  managed per executor instance and can significantly improve performance - e.g., 10 checks on the same dataset now
  execute only 1 data existence query instead of 10 (90% reduction)

### Changed

- Refactor database provider handling in executor.py
- Update dependency versions to enforce upper limits

## [0.4.1] - 2025-12-23

### Fixed

- **RegexMatchCheck model**: Fixed `check_type` literal in `_RegexMatchCheck` model from incorrect `"NullRatioCheck"` to
  `"RegexMatchCheck"`. This bug prevented YAML configurations using `check_type: RegexMatchCheck` from being parsed
  correctly.

## [0.4.0] - 2025-12-23

### Added

- **Database setup variables**: New `--database_setup_variable` (`-dsv`) option for `run` and `print` commands to
  substitute `${VAR_NAME}` placeholders in `database_setup` SQL. This enables dynamic configuration of database
  connections (e.g., different GCP projects per environment). Variables can also be provided via the
  `DATABASE_SETUP_VARIABLES` environment variable using comma-separated `VAR=value` pairs. CLI options override
  environment variables.

## [0.3.0] - 2025-12-23

### Added

- **CLI overwrites**: New `--overwrites` (`-o`) option for `run` and `print` commands to override configuration values
  at runtime. Supports flexible path-based syntax:
  - Filter values: `-o partition_date=2023-01-01` or `-o filters.partition_date=2023-01-01`
  - Filter fields: `-o filters.partition_date.column=OTHER_COL` or `-o filters.amount.operator=>=`
  - Other defaults: `-o identifier_format=column_name` or `-o monitor_only=false`
  - Bundle-level: `-o check_bundles.my_bundle.filters.partition_date=2023-01-01`
  - Check-level: `-o check_bundles.my_bundle.0.table=other_table`

### Changed

- **BREAKING**: Removed `offset` property from filter configuration. Date offsets are now specified inline in the value
  string (e.g., `yesterday-2`, `today+1`, `tomorrow-3`). This simplifies configuration and makes the offset more visible
  at the point of use.

## [0.2.0] - 2025-12-23

### Added

- AverageCheck to compute AVG over a column.
- MaxCheck to compute MAX over a column.
- MinCheck to compute MIN over a column.
- Lint (almost) all rules
- CLI subcommands: `run`, `validate`, and `print`
  - `run`: Execute checks (previously the default behavior)
  - `validate`: Validate configuration without execution
  - `print`: Print resolved configuration in model/yaml/json formats with configurable indentation
- **Filters in global defaults**: Filters can now be configured in global `defaults` and are merged with bundle-level
  and check-level filters
- **Identifier filter type**: New filter type `identifier` to mark filters that identify data partitions (e.g., shop,
  tenant)
- **Identifier format configuration**: New `identifier_format` global setting with three options:
  - `identifier` (default): Result column `IDENTIFIER` with value `column=value`
  - `filter_name`: Result column uses filter name (e.g., `SHOP_ID`), value only
  - `column_name`: Result column uses database column name (e.g., `SHOP_CODE`), value only
- **NULL value filtering**: Filters now support `null` values for `IS NULL` / `IS NOT NULL` filtering
- **Validation for identifier consistency**: When using `filter_name` or `column_name` format, all identifier filters
  must have the same filter name or column name respectively

### Changed

- Replace `creosote` with `deptry` for unused dependency checking
- Replace `pip-audit` with `uv-secure` for vulnerability checking
- Add missing type hints and migrate Optional/Union to modern union syntax
- **BREAKING**: CLI now uses subcommands. Previous `koality --config_path <file>` is now
  `koality run --config_path <file>`
- **BREAKING**: Check class constructors now use explicit parameters instead of `**kwargs` for `filters`,
  `identifier_format`, `date_info`, `extra_info`, and `monitor_only`
- **BREAKING**: Reordered keyword-only parameters in check classes: `filters`, `identifier_format`, `date_info`,
  `extra_info`, `monitor_only` (monitor_only is now last)

### Removed

- Remove dynamic CLI argument parsing (`parse_arg` utility and extra args support in `run` command)

## [0.1.0] - 2025-12-09

### Added

- Initial release of Koality - a Python library for data quality monitoring using DuckDB
- Core check classes for data validation:
  - `NullRatioCheck` - validate null ratios in columns
  - `RegexMatchCheck` - validate values against regex patterns
  - `ValuesInSetCheck` - validate values are within allowed sets
  - `RollingValuesInSetCheck` - rolling window variant of values in set check
  - `DuplicateCheck` - detect duplicate records
  - `CountCheck` - validate row counts
  - `OccurrenceCheck` - validate occurrence counts
  - `IqrOutlierCheck` - detect outliers using interquartile range
  - `MatchRateCheck` - validate match rates between two tables
  - `RelCountChangeCheck` - validate relative count changes over rolling windows
- `CheckExecutor` for orchestrating check execution with YAML configuration
- Pydantic models for configuration validation with default propagation
- CLI interface via `koality --config_path <file>`
- Support for attaching external databases (BigQuery, Postgres, etc.) through DuckDB
- Dynamic filter system for conditional check execution
- Result persistence to database tables
- Comprehensive documentation with MkDocs
- Unit and integration test suites
- GitHub Actions workflows for CI/CD and releases
- Use common `defaults` key instead of `global_defaults` and `default_args`

[Unreleased]: https://github.com/ottogroup/koality/compare/v1.1.0...HEAD
[1.1.0]: https://github.com/ottogroup/koality/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/ottogroup/koality/compare/v0.14.0...v1.0.0
[0.14.0]: https://github.com/ottogroup/koality/compare/v0.13.3...v0.14.0
[0.13.3]: https://github.com/ottogroup/koality/compare/v0.13.2...v0.13.3
[0.13.2]: https://github.com/ottogroup/koality/compare/v0.13.1...v0.13.2
[0.13.1]: https://github.com/ottogroup/koality/compare/v0.13.0...v0.13.1
[0.13.0]: https://github.com/ottogroup/koality/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/ottogroup/koality/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/ottogroup/koality/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/ottogroup/koality/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/ottogroup/koality/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/ottogroup/koality/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/ottogroup/koality/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/ottogroup/koality/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/ottogroup/koality/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/ottogroup/koality/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/ottogroup/koality/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/ottogroup/koality/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/ottogroup/koality/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/ottogroup/koality/releases/tag/v0.1.0