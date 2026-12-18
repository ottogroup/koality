# GitHub Copilot Repository Instructions

Purpose: Guide Copilot to produce accurate, minimal, and maintainable changes for this repository.

## Project context
- Name: Koality – Data quality monitoring (DQM) library using DuckDB
- Language: Python
- Key domains: data quality checks (null ratios, regex matches, values-in-set, duplicates, counts, occurrence, IQR outliers, match-rate between tables, rolling count change), YAML config, DuckDB SQL
- CLI: Click-based command `koality run --config_path <file>`

## Architecture (what matters for Copilot)
- src/koality/checks.py
  - Base classes: DataQualityCheck → ColumnTransformationCheck, TwoTableCheck, SourceQueryCheck
  - Concrete checks: NullRatioCheck, RegexMatchCheck, ValueSetCheck (a required `direction`, `values_in_set` or `set_in_values`, and its set: a fixed `value_set` or the `reference_days` days before's values; ValuesInSetCheck is its deprecated alias, `Config.deprecations`) (+ RollingValuesInSetCheck, a ValueSetCheck over a window of days), DuplicateCheck (+ composite keys: `check_columns`), DistinctRatioCheck, CountCheck, AverageCheck, MaxCheck, MinCheck, SumCheck, StddevCheck, QuantileCheck, StringLengthCheck, RangeRatioCheck, OccurrenceCheck, IqrOutlierCheck, LagCheck (a quantile of `end_column - start_column`), MatchRateCheck, RelCountChangeCheck, RelChangeCheck (a day's `aggregate` against the average of the days before), FreshnessCheck and DateGapCheck (`SourceQueryCheck`s: fetch only their `source_query`'s result, `MAX(column)` or the rows per day of a window, per distinct query: `executor.source_query_staging`), DriftCheck (PSI/KS of the day against `reference_days`), CustomSqlCheck (the user's `sql` with `{table}`/`{where}`/`{column:...}`; fetches its `columns` or `*`), ConditionCheck (a CustomSqlCheck of the share of rows meeting `condition`), ReconciliationCheck (an `aggregate`'s difference between `left_table` and `right_table`; with MatchRateCheck a `TwoTableCheck`, each table with its own filters; a table in another attached database, `left_accessor`/`right_accessor`, has its aggregate computed there by `CheckExecutor.backend_of(accessor)`, `_stage_remote_sides`), RowDiffCheck (a `TwoTableCheck` too: the share of `join_columns` keys whose `compare_columns` differ), SchemaCheck (missing or mistyped `expected` columns, or with `expected: previous` the changes since the columns the last run kept in `schema_table`, read by `Backend.read_latest`; fetches only `Backend.column_types` per table: `executor.schema_staging`)
  - `executor.CHECK_MAP` has every check type; `tests/unit/test_agents_and_readme.py` checks that the list above names each
  - Each check assembles SQL, runs via DuckDB, then compares against thresholds
  - Filters: `DataQualityCheck.get_filters()` resolves a check's `filters` (relative dates, the `date` and `identifier` filters) and `DataQualityCheck.assemble_where_statement()` builds the WHERE clause from them
  - With `defaults.aggregate_at_source`, a check whose `source_aggregate(dialect)` isn't None gets its value computed at the source: `executor.aggregate_staging` groups them per table and filters into one query in the backend's SQL (`SqlDialect.regex_match`/`row_value` where sources differ, None where the source can't; `Backend.for_table(table)` writes SQL by the table, e.g. Snowflake's days by its column types), staged as one row the check reads (checks differing only in their identifier filter's value: one `GROUP BY` query, a row per value, `aggregate_segment`)
- src/koality/executor.py
  - CheckExecutor loads YAML config, instantiates checks from CHECK_MAP, runs them, aggregates results, can persist results
  - `create_checks` makes a check per value of an identifier filter with `each: true` (`_segments`); each check's `origin` (bundle, position, index) is how reports, explain and selection find its config check, never pairing by position
  - With `each: true` and `value: "*"`, `create_checks` makes one check (`each_distinct`); after staging, `_expand_each_distinct` replaces it with a check per distinct value of its day (from the staged rows, `identifier_values_query`, or with `aggregate_at_source` its `GROUP BY` aggregates), NULL as `is_null` (`shop=NULL`, IS NULL); more than `max_identifiers` values is the check's ERROR; adaptive thresholds are applied after staging
- src/koality/models.py
  - Pydantic models validate YAML; defaults propagate from `defaults` → `check_bundles.defaults` → individual checks
- src/koality/cli.py
  - Click entrypoint invoking the executor
- src/koality/backends/
  - A `Backend` per attached-database type (`duckdb_databases().type`) reads source tables and writes `result_table` and `keys_table`: `table_ref`, `query`, `format_filter_value`, `write_results` (and optionally `write_keys`; `write_run` writes both, together where it can), `columns`, `column_types`, and optionally `plan` (for `koality explain --connect` and `validate --connect`) and `bind` (an empty relation of a query's result, for `validate --connect`)
  - `DuckDBBackend` (default, any catalog DuckDB attaches; it writes an open threshold into MySQL, SQL Server or Oracle as NULL; ClickHouse's scanned rows give some expressions, e.g. `x IS NULL`, wrong values, `SqlDialect.evaluates_scans`, so checks are computed on staged rows or by SQL that's right there, `evaluates`; MySQL's and SQL Server's extensions compute a whole query otherwise, `SqlDialect.computes_scans`, so without an accessor their checks but a row count read staged rows too), `BigQueryBackend`, `AthenaBackend` (a `DuckDBBackend` that refuses writes into Athena's read-only catalog), `SnowflakeBackend` (the community `snowflake` extension's read-only catalog bypassed: all its SQL, writes too, goes through `snowflake_query` with the attachment's `SECRET`) and `RedshiftBackend` (AWS's `redshift` extension attaches a handle, not a catalog: all its SQL goes through `redshift_query`; `aggregates_like_duckdb` is False, so nothing is aggregated there); `backend_for()` picks one, third parties add theirs via `register_backend()` or the `koality.backends` entry point group
- src/koality/comparison.py
  - The one rule by which a column is compared with a value (`condition`: filters, RangeRatioCheck's bounds, ValueSetCheck's sets) or another table's column (`aligned`: MatchRateCheck, RowDiffCheck) of another type, as DuckDB's implicit casts round (10.4 to an INTEGER's 10) or cut: by the column's DuckDB type (`SqlDialect.type_of`, `DataQualityCheck.read_column_types`), only in SQL that DuckDB runs. The MIN or MAX of a VARIANT goes by its numbers (`extreme`). A new comparison goes through it; `tests/integration/test_comparison_matrix.py` checks column types against value spellings
- src/koality/variant.py
  - DuckDB rounds a VARIANT's numbers to calculate with them and tells them apart by type: checks read them with `DataQualityCheck._number` (calculate), `_total` (sum, average) and `_distinct` (tell apart, group), and `reads_numbers` rewrites the user's SQL of a ReconciliationCheck's aggregate and a ConditionCheck's condition, by DuckDB's parse of it: the VARIANT is cast to the type its numbers have in the check's rows (`comparison.numbers_query`, one query per table and its rows, read by `DataQualityCheck._kinds_of` only for a run: `read_rows`), so DuckDB runs the SQL as of a column of that type; only a column that also has other values, or numbers no one type holds, has its functions and comparisons rewritten one by one (`_Rewriter.visit`); `tests/integration/test_variant_numbers.py` runs every check type on a VARIANT and the same numbers as DOUBLEs
- src/koality/adaptive.py
  - A check's `adaptive_thresholds` are set from its earlier results in `result_table` before it runs (`apply_adaptive_thresholds`, called by the executor); `Backend.read_results` reads that history; values koality 1 rounded widen them by the rounding, its rows told by their `INSERT_TIMESTAMP`'s microseconds (`executor.insert_timestamp` gives whole milliseconds: keep it so)
- src/koality/extensions.py
  - Installs (if missing) and loads the config's `extensions` before `database_setup`; `koality setup` installs them ahead of a run
- src/koality/utils.py
  - `identify_database_provider()` inspects attached DBs (used to pick the backend); `mask_values()` masks `database_setup` variable values (`-dsv`) in errors and logs; `substitute_variables()` fills them into `database_setup`

## Setup and developer commands
- Dependencies: `uv sync --all-groups` (the `docs` group needs a non-free-threaded CPython; `uv sync --group dev` otherwise)
- Tests: `poe test` (or `poe test_unit`, `poe test_integration`)
- Lint/format: `poe lint` (check), `poe format` (auto-fix)
- Docs (Zensical, configured in `zensical.toml`): `poe docs_serve`, `poe docs_build` (strict); needs a non-free-threaded CPython
- Security: `poe check_vulnerable_dependencies`, `poe check_unused_dependencies`, `poe check_githubactions` (zizmor on `.github/`: the workflows and `dependabot.yml`)

## Testing guidance
- Tests live in `tests/unit` and `tests/integration` with pytest markers; pytest also runs the `>>>` docstring examples in `src/` as doctests (`--doctest-modules`, marked `unit` by `src/conftest.py`), and `tests/unit/test_docstring_examples.py` runs the ```` ```python ```` (and unlabeled) ones on their own (an example imports what it uses) and checks them with ruff and ty
- Integration tests use in-memory DuckDB fixtures from `tests/integration/conftest.py`
- `tests/integration/test_backend_contract.py` runs every check type on every backend (locally: in-memory DuckDB, attached DuckDB file, SQLite, DuckLake, Delta tables in a directory) and pins each check's SQL in `tests/integration/snapshots/check_sql/`; after an intended SQL change, regenerate with `KOALITY_UPDATE_SNAPSHOTS=1 poe test_integration` and review the diff. Its SQLite, DuckLake and Delta backends are a sanctioned exception to "no external services": DuckDB downloads their `sqlite`, `ducklake` and `delta` extensions on first use (skipped when that's impossible, e.g. offline); likewise `tests/integration/test_extensions.py` downloads the `sqlite` and `httpfs` extensions, and AWS's `athena` from `aws.amazon.com`, to test installing and loading them (skipped when impossible); its backends marked `services` (Postgres, MySQL, MariaDB, SQL Server, ClickHouse, Oracle (skipped where Docker has less than 3 GB of memory; the `oracle` extension's cases without `OCI_LIB_DIR`), S3 via moto, Azure Blob Storage via Azurite, GCS via fake-gcs-server, Iceberg REST, Unity Catalog OSS, BigQuery emulator) run in Docker containers started by testcontainers, opt-in with `poe test_services` (`services` dependency group), and are excluded from `poe test`
- When adding features, include focused unit tests and, when SQL/duckdb behavior is involved, an integration test
- `tests/live/` is a sanctioned, opt-in exception to the "no external services" rule below: real BigQuery tests, marked `bigquery_live`, excluded from `poe test` and skipped unless `KOALITY_BIGQUERY_LIVE=1` plus GCP credentials are present
- `tests/live_athena/` likewise: real Amazon Athena tests (`AthenaBackend`, AWS's `athena` extension), marked `athena_live`, skipped unless `KOALITY_ATHENA_LIVE=1` plus its variables (see its `conftest.py`); never run by CI (no AWS account, no emulator), so they're untested
- `tests/live_snowflake/` likewise: real Snowflake tests (`SnowflakeBackend`), marked `snowflake_live`, skipped unless `KOALITY_SNOWFLAKE_LIVE=1` plus its variables and the ADBC Snowflake driver (see its `conftest.py`); never run by CI (no Snowflake account, no emulator), so they're untested; `tests/integration/test_snowflake_backend.py` runs the backend with DuckDB standing in for Snowflake behind a `snowflake_query` macro
- `tests/live_redshift/` likewise: real Amazon Redshift tests (`RedshiftBackend`, AWS's `redshift` extension), marked `redshift_live`, skipped unless `KOALITY_REDSHIFT_LIVE=1` plus its variables (see its `conftest.py`); never run by CI (no AWS account, no emulator), so they're untested; `tests/integration/test_redshift_backend.py` runs the backend with DuckDB standing in for Redshift behind a `redshift_query` macro
- `tests/live_databricks/` likewise: real Databricks SQL warehouse tests (the community `databricks` extension, read by the default backend), marked `databricks_live`, skipped unless `KOALITY_DATABRICKS_LIVE=1` plus its variables (see its `conftest.py`); never run by CI (no workspace, no emulator), so they're untested

## Coding style and constraints
- Make the smallest possible change; do not refactor unrelated code
- Prefer using existing utilities (e.g., filter assembly, provider detection) over new helpers
- Avoid introducing new dependencies unless strictly necessary
- Follow existing patterns for new checks: subclass appropriate base, implement SQL assembly method(s), compare to thresholds, ensure serialization/aggregation compatibility
- A new check needs two changes: the class in `checks.py` (a simple column check only sets `transformation_name` and implements `transformation_statement`) and its config model, added to the `CHECK` union in `models.py`; `executor.CHECK_MAP` looks the class up by its `check_type`; name it in the list of concrete checks above too (a unit test checks it)
- Keep comments sparse and only where non-obvious

## Configuration model expectations
- YAML → Pydantic `Config` with default propagation
- `include` (paths or glob patterns, relative to the config's file) appends the bundles of other files to `check_bundles` when the file is read, before validation (`models.include_bundles`)
- Filter system: a check's `filters` maps a name to a `FilterConfig` (`column`, `value`, `operator`, `type`: `date`/`identifier`/`other`, `parse_as_date`, the date filter's `format`, which every day of its column goes through: `SqlDialect.date_column(column, format)` in each backend's SQL), merged by name from `defaults` and the bundle's defaults (`drop_filters` leaves some out); a `TwoTableCheck` adds `filters_left`/`filters_right`; `-o name=value` overrides a filter's value in `defaults` (or sets the configuration's `name`, `database_setup`, `database_accessor`, `extension_directory` or `time_zone`); use `get_filters()` and `assemble_where_statement()`
- `time_zone` (top level) is the zone of the run's days: `utils.run_day()` within `fixed_time_zone`, which `create_checks` enters; the DuckDB session's `TimeZone` while the checks run (`CheckExecutor._session_time_zone` sets it back after); a FreshnessCheck's day end and a LagCheck's/FreshnessCheck's timestamps without a zone. A backend whose SQL computes days itself (`applies_time_zone` False: BigQuery, Snowflake, Redshift) refuses it
- `defaults.result_table`/`keys_table` are written to `database_accessor`'s database, or to `result_accessor`'s if set (e.g. a DuckDB file next to a read-only source)
- Source-specific SQL (table references, literals, reads, writes) belongs in the database's backend in `src/koality/backends/`; don't branch on the provider elsewhere

## CLI behavior
- Primary command: `koality run --config_path <file>` (see below)
- `koality --version` shows koality's and DuckDB's versions
- `koality setup --config_path <file> [--var]` installs the config's DuckDB extensions without running checks
- `koality extensions install NAME[@REPOSITORY]... [--extension_directory] [--force]` installs extensions by name, without a config; `koality extensions list` lists the installed ones
- `koality validate --config_path <file> [--var] [--connect]` validates the config as `run` loads it, warning of what is valid but likely not meant (`Config.warnings`: a check that can't fail, a new check type's value range goes into `models._VALUE_RANGES` if its value is never NULL; a variable's placeholder where none is substituted); `--connect` also binds the queries a run sends, without reading data (`CheckExecutor.find_missing_columns`): at the source (`Backend.bind`: DuckDB's binder, BigQuery's dry run, Snowflake's and Redshift's EXPLAIN) and each check's own in DuckDB on empty staged tables (`DataQualityCheck.query_error`); `Backend.columns` name lookups only where a source can't bind, and for diagnostics key columns
- A config's `include` reads only files in its directory tree, symlinks resolved (`models.include_bundles`); `--include-outside` of `run`, `validate`, `explain`, `print` and `setup` allows others
- `koality init --template | --table <t>... | --tables <glob>... [--exclude <glob>] [--database_setup] [--database_accessor] [--extension] [--date_column | --no_date_column] [-dsv] [--output]` writes a starter config; with `--table` it profiles the table (`SUMMARIZE` of its latest date's rows), proposes checks and sets thresholds around their results on that data (`src/koality/init.py`); several tables (`--table` repeated, `--tables` globs of `Backend.tables(patterns)`, the source's own catalog for BigQuery, whose patterns must name a dataset, Snowflake and Redshift) get a bundle each, one that can't be profiled is left out
- `koality print --config_path <file> [--format model|yaml|json] [--indent] [-o] [--var] [-dsv] [--show-secrets]` prints the resolved config after default propagation; `database_setup` keeps its secret (`-dsv`) `${VAR}` placeholders unless `--show-secrets`
- A config's `variables` (`${NAME}` defaults, `--var NAME=value` on run, validate, explain, print and setup; `Config.from_yaml(variables=)`) are substituted before validation in tables, accessors, `result_table`, `keys_table`, `schema_table`, `log_path`, a check's SQL, filter values and `database_setup` (`models._with_variables`); they aren't secret, unlike `-dsv`'s; a config without `variables` is untouched
- `koality schema [--included]` prints the config's JSON Schema (`models.config_json_schema`), or with `--included` that of a file `include` reads (`models.bundle_json_schema`); `docs/schema.json` and `docs/bundle-schema.json` publish them and must be regenerated (`uv run koality schema > docs/schema.json`, `uv run koality schema --included > docs/bundle-schema.json`) after a config model change, which `tests/unit/test_schema.py` checks
- `koality run --config_path <file> [--var] [--format json|junit|markdown] [--output <file>] [--no-alerts] [--progress/--no-progress] [--bundle] [--check-type] [--tag] [--exclude-tag] [--from --to]` runs the selected checks (`executor.Selection`, all by default), with `--from/--to` once per day of a range (`CheckExecutor.run(days)`, `executor.day_configs`), and writes a report of the results after the checks ran (`src/koality/report.py`: `check_records` per check, `render` per format); the executor sends the config's `alerts` (Slack, Teams, webhook; `src/koality/alerts.py`, stdlib `urllib`) after the checks ran, logging failures to send; an alert with `changes` or `on: [recovered]` compares each check's result with its last one, read before the checks run (`alerts.last_results`, `Backend.read_latest`); one with `include_values: false` is made of the record fields `alerts._VALUE_FREE_FIELDS` lists alone (a new field of `check_records` isn't sent until it's added there)
- `koality explain --config_path <file> [--var] [--bundle] [--check-type] [--tag] [--exclude-tag] [--format text|json] [--connect] [--price-per-tib] [--compare-aggregate-at-source]` shows each check's resolved filters, thresholds and SQL plus the per-table fetch queries, without reading data (`src/koality/explain.py`; the fetch SQL comes from `executor.data_requirements` and `executor.fetch_query`); with `--connect`, a backend's `plan_estimate` bytes (BigQuery's dry runs) add up to the run's estimate (`cost`)
- Executor coordinates loading config, running checks, aggregating results, and optional persistence

## Security and privacy
- Never hardcode or commit secrets
- Keep examples and tests self-contained (in-memory DuckDB); do not call external services

## PR expectations
- Add/adjust only the code required for the task
- Update or add tests directly related to the change; keep existing behavior intact
- Run `poe lint` and `poe test` locally; ensure both pass

## How Copilot should respond when editing this repo
- Be concise; propose surgical diffs touching the minimum lines/files
- Reuse repo commands and architecture; don’t invent new workflows
- For SQL, prefer portable DuckDB-compatible syntax; checks run on DuckDB, source-specific SQL goes in a backend
- If adding a new check, document it briefly in code and add minimal tests validating SQL and threshold behavior
