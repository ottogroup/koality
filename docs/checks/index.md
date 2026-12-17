# Checks

Each check computes one value from a table's rows, e.g. the share of NULLs in a column, and passes if the value is
within its thresholds. A page per check shows an example, its options, how its value is computed, the SQL koality
generates for the example and the pitfalls to know.

**Values of a column**

| Check | Value |
|---|---|
| [`NullRatioCheck`](null_ratio.md) | the share of NULL values |
| [`RegexMatchCheck`](regex_match.md) | the share of values matching a regular expression |
| [`ValueSetCheck`](value_set.md) | the share of values in a set, or of the set's values that occur; the set fixed or the values of the days before |
| [`RollingValuesInSetCheck`](rolling_values_in_set.md) | the share of values in a set over the checked day and the days before it (14 by default) |
| [`DistinctRatioCheck`](distinct_ratio.md) | the distinct values divided by the values, e.g. 1 for a key |
| [`RangeRatioCheck`](range_ratio.md) | the share of values within a range |
| [`StringLengthCheck`](string_length.md) | the shortest, longest or average length of a text column's values |
| [`DuplicateCheck`](duplicate.md) | the number of repeated values, or of repeated combinations (a composite key) |
| [`OccurrenceCheck`](occurrence.md) | how often the most (or least) frequent value occurs |

**Statistics of a column or table**

| Check | Value |
|---|---|
| [`CountCheck`](count.md) | the number of rows, values or distinct values |
| [`AverageCheck`](average.md) | the average of a column |
| [`MaxCheck`](max.md), [`MinCheck`](min.md) | the largest, the smallest value of a column |
| [`SumCheck`](sum.md) | the sum of a column |
| [`StddevCheck`](stddev.md) | the standard deviation of a column |
| [`QuantileCheck`](quantile.md) | a quantile of a column, e.g. the median |

**Changes over time**

| Check | Value |
|---|---|
| [`RelCountChangeCheck`](rel_count_change.md) | the change of the day's count from the average of the days before |
| [`RelChangeCheck`](rel_change.md) | the change of the day's aggregate (e.g. a sum) from the average of the days before, optionally of the same weekday |
| [`IqrOutlierCheck`](iqr_outlier.md) | the day's value, with thresholds from the interquartile range of the days before |
| [`DriftCheck`](drift.md) | how much the day's distribution of a column differs from the days before (PSI or KS) |
| [`FreshnessCheck`](freshness.md) | the time since the latest value of a timestamp column, e.g. hours since the last load |
| [`LagCheck`](lag.md) | a quantile of the time between two timestamps of a row, e.g. from an event to its load |
| [`DateGapCheck`](date_gap.md) | the number of days without rows in a window, e.g. of the last 90 days |

**Tables**

| Check | Value |
|---|---|
| [`MatchRateCheck`](matchrate.md) | the share of a table's rows with a match in another table |
| [`ReconciliationCheck`](reconciliation.md) | the difference of an aggregate (e.g. the row count or a sum) between two tables, e.g. a load's target and its source |
| [`RowDiffCheck`](row_diff.md) | the share of keys whose rows differ between two tables, e.g. a migrated table and its source |
| [`SchemaCheck`](schema.md) | the number of expected columns a table lacks or has with another type, optionally also of its unexpected or forbidden columns |

**Your own**

| Check | Value |
|---|---|
| [`ConditionCheck`](condition.md) | the share of rows meeting your own condition across their columns, e.g. `delivered_at >= ordered_at` |
| [`CustomSqlCheck`](custom_sql.md) | the value of your own SQL query |

**Deprecated** (removed in koality 3.0; `koality validate` and `koality run` warn about it)

| Check | Replaced by |
|---|---|
| [`ValuesInSetCheck`](values_in_set.md) | `ValueSetCheck` with `direction: values_in_set`, under the same metric name |

## How a check runs

1. **The rows:** the check's [filters](../configuration.md#filtering) select the rows, typically one day's
   (a filter with `type: date`).
2. **Missing data:** if there are none, the check fails as `data_exists`, without computing its value, unless its
   [`missing_data`](#missing-data) says otherwise. A table that doesn't exist stops the run with an error (exit
   code 2).
3. **The value:** otherwise its query computes the value (`koality explain` shows the query).
4. **The result:** the check passes (`SUCCESS`) if `lower_threshold <= value <= upper_threshold`, and fails (`FAIL`)
   otherwise, also if the value is NULL. A query that errors gives `ERROR`. So does, before that, an error of the
   filters or the column in the query whether its data exists, of the SQL (e.g. a misspelled or invalid filter
   column, a function that doesn't exist) or of the data (a value that can't be cast or doesn't match a date filter's
   `format`), and the other checks run. With a `database_accessor`, an error of the table's fetch, which its checks
   share, is the `ERROR` of the checks whose own fetch fails with it
   ([#766](https://github.com/ottogroup/koality/issues/766)). One of the data shows only when the rows are read, so
   the table is then fetched for fewer checks at a time, at most 16 more times; if that doesn't tell the checks
   apart, or the source is BigQuery, Snowflake or Redshift, it's the `ERROR` of all of them
   ([#804](https://github.com/ottogroup/koality/issues/804)). If only checks fetched together fail, as one's column
   can't be read on another's rows, they read the rows fetched apart, without their diagnostics' `key_columns`
   ([#819](https://github.com/ottogroup/koality/issues/819)). The same rule holds for what a check
   fetches by itself: a latest value or date gaps, a side in another database, a `SchemaCheck`'s column types
   ([#767](https://github.com/ottogroup/koality/issues/767)). A source in its own SQL (BigQuery, Snowflake,
   Redshift) raises its errors as types that don't tell what failed (e.g. a denied permission as an error of the SQL,
   an SQL error as a plain or IO error): there, any error of a check's own query but a missing table is the check's
   (not of a `SchemaCheck`'s column types, which stops the run); a table's fetch, which its checks share, takes only
   an error of DuckDB's types of SQL errors (e.g. BigQuery's binder error) for some checks' own, and stops the run if
   every check reading the table fails. A missing table, an interruption and other errors (e.g. of the
   connection or a broken file) stop the run
   ([#747](https://github.com/ottogroup/koality/issues/747), [#749](https://github.com/ottogroup/koality/issues/749)).
   With [`adaptive_thresholds`](#adaptive-thresholds), the thresholds come from the check's earlier values.
5. **Diagnostics:** a failed check of most types runs one more query to show what made it fail, e.g. the values
   that aren't in the set, which its failure message lists ([diagnostics](../results.md#diagnostics)). They're values
   of your data, which may be personal (e.g. e-mail addresses): see
   [Personal data](../results.md#personal-data).

A check with `monitor_only: true` records its value as `MONITOR_ONLY` without comparing it. Missing data still fails
it. A check with `severity: warning` is compared as usual, but crossing its thresholds gives `WARN` instead of
`FAIL`: it's reported, alerted and written to the log file, with its diagnostics, but doesn't fail the run, e.g. for
a new or noisy check. Its missing data and errors still fail the run. `monitor_only` wins over it: such a check
isn't compared, so it doesn't warn either (e.g. in a trial run with `-o defaults.monitor_only=true`). The [results](../results.md) page describes the results and how they set `koality run`'s exit code.

### Missing data

`missing_data` (a check's, or in `defaults` or a bundle's `defaults`) sets what filters that select no rows give:

| `missing_data` | Result |
|---|---|
| `fail` (default) | the check fails as `data_exists` (`FAIL`), also with `monitor_only` or `severity: warning` |
| `warn` | a `data_exists` warning (`WARN`): reported, alerted (`on: [warn]`) and written to the log file, without failing the run |
| `pass` | the check runs on no rows: a `CountCheck` (0), `RelCountChangeCheck` or a `RelChangeCheck` of `count` or `distinct_count` (−100% from the days before), `CustomSqlCheck` (its query's value, e.g. a `COUNT(*)`'s 0), `ReconciliationCheck` or `RowDiffCheck` (e.g. the right table's rows against none on the left) compares its value with its thresholds; a NULL value, and any other check, passes (`SUCCESS`, or `MONITOR_ONLY`) without a value |

For example, a count that should be 0, or a table without rows on weekends:

```yaml
- check_type: CountCheck          # no failed jobs: no rows is a count of 0, which passes
  check_column: "*"
  upper_threshold: 0
  missing_data: pass
  filters:
    status: {column: status, value: failed}
```

A check of two tables (`MatchRateCheck`, `ReconciliationCheck`, `RowDiffCheck`) with rows in one of them isn't
without rows: with `pass`, it runs as usual, e.g. a match rate of 0 against an empty right table, and a NULL fails
(e.g. a relative difference from a left table without rows); a `MatchRateCheck` without rows on the left passes
without a value. A NULL passes only if neither table has rows.

A check that passes without running isn't validated either: e.g. a misspelled `check_column` shows only on a day
with rows. A table that doesn't exist isn't missing data: it still stops the run (or fails as `table_exists`). With `pass`, a
check without a value writes its own result (`VALUE` NULL) to `result_table`, which
[adaptive thresholds](#adaptive-thresholds) skip; with `warn`, the `data_exists` result has `RESULT` `WARN`.

## Options of every check

| Option | Default | Meaning |
|---|---|---|
| `check_type` | | which check, e.g. `NullRatioCheck` |
| `table` | | the table to check, in the `database_accessor` database (`MatchRateCheck`, `ReconciliationCheck` and `RowDiffCheck` have `left_table` and `right_table`) |
| `check_column` | | the column to check (`"*"` for row counts) |
| `filters` | | the filters selecting the rows; see [Filtering](../configuration.md#filtering) |
| `lower_threshold` | no lower bound | the smallest passing value; not `inf` |
| `upper_threshold` | no upper bound | the largest passing value; not below `lower_threshold`, nor `-inf` |
| `monitor_only` | `false` | record the value without failing the run |
| `severity` | `error` | `warning`: crossing the thresholds warns (`WARN`) without failing the run |
| `missing_data` | `fail` | `warn` or `pass`: what filters that select no rows give ([below](#missing-data)) |
| `extra_info` | | text appended to the failure message |
| `date_info` | | text shown after the date in the failure message |
| `tags` | | names to select checks by: `koality run --tag`, `--exclude-tag` ([details](../getting-started.md#run-some-of-the-checks)) |
| `diagnostics` | enabled, 10 values | what a failed check reports; `false` turns it off ([diagnostics](../results.md#diagnostics)) |
| `adaptive_thresholds` | | thresholds from the check's history in `result_table` ([below](#adaptive-thresholds)) |
| `metric_name` | generated | the check's metric name (letters, digits and `_`, not starting with a digit) instead of e.g. `price_range_ratio`; not of a `CustomSqlCheck`, `ConditionCheck` or `ReconciliationCheck`, whose `name` is their metric name |
| `cast` | | the types a check of one table reads its columns as, e.g. `DATE` or `{amount: DECIMAL(18, 2)}` ([details](../configuration.md#reading-columns-as-another-type)); not of a `SchemaCheck` |
| `drop_filters` | | names of the defaults' filters the check doesn't take ([details](../configuration.md#dropping-default-filters)) |
| `fetch_in_parts` | `true` | `false` keeps the one fetch of the check's tables, for all their checks ([details](../configuration.md#fetching-a-table-in-parts)) |

Every option can also be set in the global `defaults` or a bundle's `defaults`, and the check inherits it from there
(see [Check Bundles](../configuration.md#check-bundles)), except `metric_name`, which would name every check alike.

Two checks may not measure different values as the same metric of the same table, column and identifier (e.g. two
`RangeRatioCheck`s of a column with different ranges, or two `NullRatioCheck`s with different filters): their rows in
`result_table` and `adaptive_thresholds`' history couldn't be told apart, so the configuration is rejected; give one
a `metric_name`. Checks measuring the same value may share it, e.g. once with `monitor_only` and once failing the run,
or two `CustomSqlCheck`s or `ConditionCheck`s that differ only in `columns`.

This holds for checks whose results have the same `DATE`: a check of another day may share the metric. A check
without a date filter (or whose date filter has no value) writes the run's day, as one with `value: today` does, so
the two are rejected. Next to a fixed date (e.g. `value: 2024-01-10`), such a check is rejected only on that day: a
scheduled run fails then, though it passed the days before, so give one of them a `metric_name` up front
([#463](https://github.com/ottogroup/koality/issues/463)).

A check needs a `lower_threshold`, an `upper_threshold` or both (except an `IqrOutlierCheck`, which computes them):
without, it would pass on every non-NULL value, so the configuration is rejected
([#409](https://github.com/ottogroup/koality/issues/409)); `monitor_only: true` records the value on purpose, and
[`adaptive_thresholds`](#adaptive-thresholds) set them from the check's history. Thresholds that include every value a
check can have, such as a share's `upper_threshold: 1` (likely meant: `lower_threshold: 1`) or a count's
`lower_threshold: 0`, let it pass whatever the data's values: `koality validate`, `explain` and `run` warn of them,
for the checks whose value is always in a known range (not those whose value may be NULL, which fails, e.g. a
`DistinctRatioCheck` of a column of NULLs) ([#866](https://github.com/ottogroup/koality/issues/866)).

## A window of days

A check of a column's values or statistics computes its value from the date filter's day alone; with `window_days`,
from the rows of a window of that many days instead, the date filter's day included, e.g. a `NullRatioCheck` over
the last week where one day has too few rows to say much
([#479](https://github.com/ottogroup/koality/issues/479)):

```yaml
checks:
  - check_type: NullRatioCheck
    table: orders
    check_column: customer_id
    window_days: 7          # the day and the 6 days before it
    upper_threshold: 0.01
    filters:
      day:
        column: order_date
        value: yesterday
        type: date
```

- The checks taking it: `NullRatioCheck`, `RegexMatchCheck`, `ValueSetCheck` with a `value_set`, `DistinctRatioCheck`,
  `RangeRatioCheck`, `StringLengthCheck`, `DuplicateCheck`, `OccurrenceCheck`, `AverageCheck`, `MaxCheck`,
  `MinCheck`, `SumCheck`, `StddevCheck`, `QuantileCheck` and `LagCheck`. Not a `CountCheck`, whose daily counts a
  `RelCountChangeCheck` compares, nor the checks that read the days before of their own (e.g. a `ValueSetCheck` with
  `reference_days`, a `RollingValuesInSetCheck` or an `IqrOutlierCheck`).
- From 2 to 3660 days; it needs a filter with `type: date` of one day (operator `=`), with column and value.
- The result's `DATE` is the date filter's day; its metric name ends in `_<window_days>d` (e.g.
  `customer_id_null_ratio_7d`), so the windowed and the daily results of a column don't share a key in
  `result_table`. A `metric_name` replaces the whole name.
- Missing data is a window without rows: a day without rows in a window with some is checked, so a daily check
  (e.g. a `CountCheck`) of the table notices a missing day.
- The run fetches (or, with `aggregate_at_source`, computes at the source) the window's rows; the diagnostics list
  those of the window too, as do a failed check's failing keys in `keys_table`: a row of an earlier day of the window
  is listed again by a later day's run.
- It isn't taken from the defaults (where it may be a `DateGapCheck`'s): set it on the check.

## Adaptive thresholds

Instead of fixed thresholds, a check can learn them from its own earlier values, which every run appends to the
[`result_table`](../results.md#the-result-table): a count of rows that is usually about 100 fails at 300, and the
thresholds follow the data as it grows, without rescanning the source's history (as
[`IqrOutlierCheck`](iqr_outlier.md) does).

```yaml
defaults:
  result_table: dqm_results       # the history; adaptive thresholds need it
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
      - check_type: CountCheck
        check_column: "*"
        lower_threshold: 1        # a hard limit, which always applies
        adaptive_thresholds:
          method: iqr             # iqr | zscore | pct_change
          window_days: 28         # the history: the 28 days before the check's date
          min_history: 7          # warm-up: until 7 of them have a value, only the fixed thresholds apply
      - check_type: CountCheck
        check_column: shop_id
        adaptive_thresholds:
          period: 7               # only the same weekday: for data with a weekly pattern
          window_days: 56         # the 8 same weekdays before (by default 28 of them: 196 days)
          min_history: 4
      - check_type: NullRatioCheck
        check_column: customer_id
        adaptive_thresholds:
          how: upper              # only an upper threshold: fewer NULLs are fine
```

Before the checks run, koality reads each such check's history from `result_table`: the values of its earlier
results (the same metric, table, column and identifier) on the `window_days` days before its date, the last run's
per day, without errors. Values that failed or warned stay in the history unless `exclude_failed` is set (see below).
From them, `method` sets the thresholds:

| `method` | Thresholds | `factor` by default |
|---|---|---|
| `iqr` | the quartiles Q1 − `factor` × IQR and Q3 + `factor` × IQR (IQR = Q3 − Q1); robust to earlier outliers | 1.5 |
| `zscore` | the mean ± `factor` × the standard deviation | 3 |
| `pct_change` | the mean ± `factor` × the mean (e.g. 0.5: ±50%); for values that barely vary | 0.5 |

- **Weekly patterns:** with `period`, only every `period`th day before the check's date counts (as
  [`RelChangeCheck`'s](rel_change.md)), e.g. `period: 7`: the same weekday, so that fewer rows on weekends neither
  fail every weekend nor widen the weekdays' thresholds. `window_days` then holds `window_days // period` such days
  (by default 28 of them: `window_days` is 28 × `period`, at most 3660), which `min_history` counts: by default 7, or
  those days if they're fewer (`window_days: 28` with `period: 7`: 4, so that a single day without a value means
  only the configured thresholds apply).
- **Hard limits:** the thresholds from history lie within the configured `lower_threshold` and `upper_threshold`,
  which always apply. `how: upper` or `how: lower` takes only one threshold from history; the other stays as
  configured.
- **Warm-up:** with fewer than `min_history` values (e.g. the first runs, or after a new identifier), only the
  configured thresholds apply.
- **Earlier anomalies:** by default, a value that failed (or warned) stays in the history, so one anomaly widens the
  `zscore` thresholds (and, less so, `pct_change`'s) of the next `window_days` days (with `period`, of the same
  days of the period only), until later anomalies pass;
  `iqr` barely moves, so it's the method to prefer for data with anomalies. `exclude_failed: true` leaves out the
  days whose last result with a value was `FAIL` or `WARN` (not `MONITOR_ONLY`, which isn't compared, nor a later
  `ERROR`); they count as days without
  a value towards `min_history`, so leave room: with `min_history` equal to the window's days (`window_days //
  period`, the default below 7 of them), a single failed day means only the configured thresholds apply until it
  leaves the window, with a warning.
  Its trade-offs:
    - The history loses the normal days that failed too: with `zscore` and a small `factor` (e.g. 2, which fails
      about one normal day in 20), the thresholds narrow run by run. Keep `zscore`'s default `factor` of 3.
    - A lasting change of level, or a recurring one (e.g. fewer rows on weekends, which `period` avoids), keeps
      failing until fewer than `min_history` values remain in the window; then the configured thresholds apply, and
      the new level's values make up the history from there on. A history of identical values (see below) thus stays locked at that value.
- **Results:** the applied thresholds are the result's `LOWER_THRESHOLD` and `UPPER_THRESHOLD`, in the failure
  message, the [reports](../results.md#reports) and `result_table`. Rounded outwards to six significant digits,
  without counting a bound's floating-point error (e.g. 0.105, not 0.105001).
  If those from history lie entirely outside the configured ones, the configured ones apply.
- **Values that never change:** for `iqr` and `zscore`, a history of identical values (e.g. a NULL ratio that is
  always 0) gives that value as both thresholds, so any change fails; use `pct_change` (for a value other than 0,
  whose `pct_change` thresholds are 0 too) or a fixed threshold.
- **After upgrading from koality 1.x:** it wrote the values of `NullRatioCheck`, `MatchRateCheck`,
  `RelCountChangeCheck` and `FreshnessCheck` rounded to 3 decimals, and `DriftCheck`'s to 4. While a history has such a
  value, the thresholds from it are wider by that rounding (0.0005, or 0.00005), so that the same data doesn't fail;
  once the last one has left the window, they're those of the values alone
  ([#862](https://github.com/ottogroup/koality/issues/862)).
- **Checks with the same history:** two checks of a run with the same metric, table, column and identifier (e.g.
  a `RegexMatchCheck` once with `monitor_only` and once failing the run; checks with different patterns are rejected,
  see [Options of every check](#options-of-every-check)) can't be told apart in `result_table`, so they keep
  their configured thresholds, with a warning. Within one run only: give each configuration its own `result_table`,
  or keep a check's metric, table, column and identifier when its definition (e.g. a pattern) changes in mind, as
  its history then still holds the old definition's values.
- **Reading the history:** if `result_table` can't be read (other than not existing yet), the run stops with an
  error (exit code 2) rather than run the checks without their thresholds.
- **Defaults:** set in `defaults` or a bundle's `defaults`, `adaptive_thresholds` merge key by key, so a check's
  `how: upper` keeps their `method`.
- `koality explain` shows a check's adaptive thresholds; `IqrOutlierCheck` takes none (a default doesn't apply to it).
