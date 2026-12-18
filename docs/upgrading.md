# Upgrading from 1.x to 2.0

koality 2.0 runs on the same Python (3.12 or newer) and the same dependencies as 1.1.0 (DuckDB 2). One change needs
nearly every configuration edited: **`ValuesInSetCheck` is [removed](#removed-valuesinsetcheck)**, and every
configuration of 1.x's `koality init` has one. Once it's replaced, most configurations run unchanged: compared on the
same data before the release, about 85% of some 300 configurations that 1.1.0 accepts (every 1.1.0 check type and
option, in DuckDB, an attached DuckDB file and SQLite, with and without `aggregate_at_source`) gave the same exit code,
values, results and rows in `result_table`. This page lists the rest, grouped by what you notice, each with what to
do. The
[changelog](https://github.com/ottogroup/koality/blob/main/CHANGELOG.md) marks the changes that need you to act
**BREAKING**; this page also has the fixes that change a value or an output you may rely on
([#867](https://github.com/ottogroup/koality/issues/867)).

## How to upgrade

1. Replace each `ValuesInSetCheck` with a `ValueSetCheck` with `direction: values_in_set`
   ([below](#removed-valuesinsetcheck)).
2. Read the sections below for the check types and options you use.
3. Run `koality validate --config_path checks.yaml` (and `--connect` where the job can reach the database) with
   koality 2.0: it reports a remaining `ValuesInSetCheck` and the other
   [configurations 2.0 refuses](#configurations-that-are-now-refused), and warns of thresholds that can't fail.
4. Try a run before the scheduled one, writing next to the 1.x run's tables and log: copy `result_table`
   (`CREATE TABLE dqm_results_v2 AS SELECT * FROM dqm_results`), so that adaptive thresholds read the history, and run
   `koality run --config_path checks.yaml -o result_table=dqm_results_v2 --no-alerts --format json --output v2.json`,
   with `-o keys_table=dqm_keys_v2` and `-o log_path=v2.log` if the configuration sets them. Compare each check's
   `result` and `value` with the last run of 1.x; the differences should be among those below.
5. Rename the history of the [identifiers that changed](#identifiers-that-changed), if you have any.
6. Pin the new major version, e.g. `koality>=2,<3`.

## Removed: `ValuesInSetCheck`

`ValuesInSetCheck` is removed ([#452](https://github.com/ottogroup/koality/issues/452),
[#964](https://github.com/ottogroup/koality/issues/964)): `koality validate` and `koality run` refuse a configuration
that has one (exit code `2`), naming what replaces it. **Every configuration of 1.x's `koality init` has one.** Replace
it with a `ValueSetCheck` with `direction: values_in_set`, which measures the same value under the same metric name
(`<column>_values_in_set_ratio`), so its history in `result_table` (e.g. of its `adaptive_thresholds`) carries over:

```yaml
checks:
  - check_type: ValueSetCheck   # was: ValuesInSetCheck
    table: orders
    check_column: status
    value_set: [open, shipped, cancelled]
    direction: values_in_set    # new: required
    lower_threshold: 1.0
```

A `check_type: ValuesInSetCheck` in a bundle's or the configuration's `defaults` takes the same change, with
`direction: values_in_set` next to it. In Python, `ValueSetCheck(..., direction="values_in_set")` replaces
`koality.checks.ValuesInSetCheck(...)`; `--check-type ValuesInSetCheck` of `koality run` and `explain` becomes
`--check-type ValueSetCheck`.

## Results that change

The same configuration and data can give another value or result. Each change is either a fix of a value 1.x got
wrong or a threshold 1.x let pass, so the remedy is to look at the data, then adjust the threshold if the new result
is one you accept.

### Ratios and ages aren't rounded

1.x rounded some values before comparing them with the thresholds, so a strict threshold let a little through:

| Check | 1.x | 2.0 |
|---|---|---|
| `NullRatioCheck`, `MatchRateCheck` ([#544](https://github.com/ottogroup/koality/issues/544)) | 3 decimals: `upper_threshold: 0` passed up to 0.05% NULLs (1 in 3,000 rows: `0.0`) | unrounded: `0.00033` fails it |
| `RelCountChangeCheck` ([#584](https://github.com/ottogroup/koality/issues/584)) | 3 decimals: a threshold of 0 passed a change of up to ±0.0005 | unrounded, e.g. `0.15384615384615385`, not `0.154` |
| `FreshnessCheck` ([#643](https://github.com/ottogroup/koality/issues/643)) | 3 decimals: an age of 24 hours and a second passed `upper_threshold: 24` | unrounded |
| `DriftCheck` ([#643](https://github.com/ottogroup/koality/issues/643)) | 4 decimals: a PSI of 0.00004 passed `upper_threshold: 0` | unrounded, e.g. `7.7e-08`, not `0.0` |

**What to do:** a configuration that `koality init --table` of 1.x wrote has `upper_threshold: 0.0` for a ratio that
rounded to 0 on the profiled day, which a single NULL now fails. Keep the strict threshold if a single offending row
should fail, or allow what 1.x allowed: `upper_threshold: 0.0005` (a `MatchRateCheck`'s `lower_threshold: 0.9995`).
Likewise, widen a `RelCountChangeCheck`'s threshold of 0 by 0.0005, a `FreshnessCheck`'s by 0.0005 of its `unit` and a
`DriftCheck`'s by 0.00005.
`VALUE` in `result_table` has more decimals; for adaptive thresholds on 1.x's rounded history, see
[Rounded values in the history](#rounded-values-in-the-history).

### The session's time zone is UTC

koality's own DuckDB connection runs in UTC (`SET TimeZone = 'UTC'`), as its days (`today`, `yesterday`) always were
([#422](https://github.com/ottogroup/koality/issues/422)). On a machine whose time zone isn't UTC (CI runners and
containers mostly are), this changes:

- a date filter on a `TIMESTAMPTZ` column selects the rows of the UTC day, not of the machine's day (a machine in
  Europe/Berlin selected 2,995 of a day's 3,000 rows, now all);
- a `FreshnessCheck` of a `TIMESTAMPTZ` column cuts the day and measures the age in UTC (1.x mixed the two: its age
  was off by the zone's offset);
- your own SQL's time functions (`current_date`, `date_trunc('day', ...)` of a `TIMESTAMPTZ`) in a `CustomSqlCheck` or
  `database_setup`.

**What to do:** nothing if your days are UTC days. If they are local days, set the new `time_zone`, which also makes
`today`, `yesterday` and the results' `DATE` local days ([details](configuration.md#time_zone)):

```yaml
time_zone: Europe/Berlin
```

To keep 1.x's session time zone without changing anything else, set it in `database_setup` instead:
`SET TimeZone = 'Europe/Berlin';`. A connection you pass to `CheckExecutor` keeps its own time zone, unless the
configuration has a `time_zone`.

### A `value_set` with numbers on a text column

A `ValuesInSetCheck` (a `ValueSetCheck` in 2.0) or `RollingValuesInSetCheck` whose `value_set` has a number or boolean
compares it as text with a text or ENUM column: 1.x let DuckDB cast the column to the numbers' type, so `'01'` counted
as `1` and a text that isn't a number was an error ([#546](https://github.com/ottogroup/koality/issues/546)).
`[9, 100, 1]` of the values `'9'`, `'100'`, `'5'` and `'01'` was 0.75 and is 0.5. A boolean is the text `'true'` or
`'false'`.

**What to do:** write the set as the column's text (`['9', '100', '01']`), or compare numbers with
`cast: INTEGER` on the check.

A `cast`, new in 2.0, adds its type to the metric name (`status_as_integer_values_in_set_ratio`), so the check's
history starts anew; a `metric_name` keeps the old name.

### Values compared with a column of another type

A filter's value, a `RangeRatioCheck`'s bounds, a `value_set` and the columns a `MatchRateCheck` joins are compared
with a column of another type by one rule, without rounding or cutting either side
([details](configuration.md#comparing-a-value-with-a-column-of-another-type); [#838](https://github.com/ottogroup/koality/issues/838),
[#841](https://github.com/ottogroup/koality/issues/841), [#842](https://github.com/ottogroup/koality/issues/842),
[#843](https://github.com/ottogroup/koality/issues/843), [#861](https://github.com/ottogroup/koality/issues/861)).
DuckDB rounded or cut one to the other's type without an error, so these select other rows or match other keys now:

- a quoted number with an integer or `DECIMAL` column: `"10.6"` no longer equals 11;
- a number with a text or JSON column: `10` no longer selects `'10.4'` (it still selects `'10'`, `'010'` and
  `'10.0'`), and a JSON column's 10.4 is no longer within `max_value: 10`;
- a timestamp with a `DATE` column: `"2024-01-01T12:00:00"` no longer equals the day, and its time zone is no
  longer dropped; with a `TIME` column, a timestamp or a day alone is an `ERROR`;
- a `DOUBLE` or `FLOAT` column no longer equals an integer it can't hold (`id = 9007199254740993` selected
  9007199254740992);
- a `MatchRateCheck` of two columns of different types: text `'10.4'` no longer equals the number 10;
- a `VARIANT` column's numbers are compared, summed and ordered as numbers, whatever their types
  ([#850](https://github.com/ottogroup/koality/issues/850), [#851](https://github.com/ottogroup/koality/issues/851)).

**What to do:** where a check selects other rows than you meant, write the value as the column holds it, or set a
`cast` on the check.

### Checks that are now an `ERROR`

Each of these gave a value that didn't mean what the check says; the error names the remedy (a `cast` renames the
metric, [see above](#a-value_set-with-numbers-on-a-text-column)).

| Check | 2.0 | What to do |
|---|---|---|
| `MaxCheck`, `MinCheck`, `RelChangeCheck` with `aggregate: min` or `max`, a `ReconciliationCheck`'s `MIN`/`MAX` of a text column read as a number ([#837](https://github.com/ottogroup/koality/issues/837)) | `ERROR`: text sorts `'9'` above `'100'`, so `upper_threshold: 50` passed. An ENUM, JSON or BLOB column too, and e.g. a SQLite `DECIMAL` column of a table that DuckDB created in the SQLite file, which DuckDB reads as text | `cast: DOUBLE` on the check; in a `ReconciliationCheck`, `MAX(CAST(x AS DOUBLE))` |
| the same of a `UNION` or `BIT` column, and a range filter or `RangeRatioCheck` of a `UNION` ([#864](https://github.com/ottogroup/koality/issues/864)) | `ERROR` | check a member (`check_column: amount.num`), or a `BIT` with `cast: HUGEINT` |
| a filter, `RangeRatioCheck` bound or `value_set` of a number or a boolean on a `BIT` column ([#924](https://github.com/ottogroup/koality/issues/924)) | `ERROR`: `x = 5` found no rows, `x > 5` was a Binder Error | the bits as text, e.g. `value: "101"`, or a cast column, e.g. `column: CAST(x AS HUGEINT)` |
| `StringLengthCheck` of a column that isn't text ([#868](https://github.com/ottogroup/koality/issues/868)) | `ERROR`: a `LIST`'s length was its number of elements | `cast: VARCHAR`, or a `CustomSqlCheck` with `MAX(len({column:tags}))` |
| `FreshnessCheck` with only an `upper_threshold`, whose column's latest value is more than a day ahead ([#865](https://github.com/ottogroup/koality/issues/865)) | `ERROR`: its negative age passed any `upper_threshold`, also of a table whose loads had stopped | a `lower_threshold` if the column may be in the future (e.g. a planned date), else a filter leaving such rows out |
| `FreshnessCheck` of a `TIME` or `INTERVAL` column ([#868](https://github.com/ottogroup/koality/issues/868)) | `ERROR`, not the hours since 1970 | a column with a day |

An `IqrOutlierCheck` or `DriftCheck` of a day whose rows are all NULL in its column fails with its own metric and the
value NULL, not as missing data (`data_exists`), so `missing_data: pass` or `warn` no longer lets a column that went
entirely NULL pass; with `monitor_only: true` it's `MONITOR_ONLY`, with `severity: warning` a `WARN`
([#886](https://github.com/ottogroup/koality/issues/886)). A dashboard of `result_table` that looks for these checks'
`data_exists` rows finds such a day under the check's metric with a NULL `VALUE`.

### Identifier filters

Two identifier filters select other rows, and their results get a new identifier (see
[Identifiers that changed](#identifiers-that-changed)):

- `value: null` with `operator: "!="` selects `IS NOT NULL`; 1.x dropped the filter and read every row, named as the
  [identifier placeholder](identifier_placeholder.md) (`shop=ALL`). Now `shop!=NULL`: 2,700 of 3,000 rows where 1.x
  read 3,000 ([#551](https://github.com/ottogroup/koality/issues/551),
  [#593](https://github.com/ottogroup/koality/issues/593)).
- An unquoted YAML date as a filter's value (`value: 2024-01-10`) is the date, as when quoted: on a text column, 1.x
  compared `'2024-01-10 00:00:00'`, selected nothing and failed with missing data; now it selects the day's rows. As
  an identifier filter's value, its results are `day=2024-01-10`, not `day=2024-01-10 00:00:00`
  ([#432](https://github.com/ottogroup/koality/issues/432)). An unquoted ISO timestamp (`2024-03-20T12:00:00Z`) is
  the text it's written as, not Python's text of a datetime (`2024-03-20 12:00:00+00:00`), which a text column of ISO
  timestamps didn't match ([#682](https://github.com/ottogroup/koality/issues/682)).

### Values 1.x got wrong

These are fixes; a check near its threshold may flip. The [changelog](https://github.com/ottogroup/koality/blob/main/CHANGELOG.md)'s
"Fixed" section has the rest.

| Check | What changes |
|---|---|
| `RelCountChangeCheck` from no rows on the days before ([#443](https://github.com/ottogroup/koality/issues/443)) | infinity, which an `upper_threshold` fails, not 0 |
| `ReconciliationCheck` with a negative left aggregate ([#548](https://github.com/ottogroup/koality/issues/548)) | its relative difference has the other sign, also in [the history](#a-reconciliationchecks-sign) |
| `ReconciliationCheck` of `DOUBLE` sums ([#644](https://github.com/ottogroup/koality/issues/644), [#676](https://github.com/ottogroup/koality/issues/676)) | a difference within floating-point error is 0 |
| `DriftCheck` with `bins` ([#665](https://github.com/ottogroup/koality/issues/665), [#703](https://github.com/ottogroup/koality/issues/703), [#863](https://github.com/ottogroup/koality/issues/863), [#872](https://github.com/ottogroup/koality/issues/872)) | exact bin edges; values below a repeated value that fills the lowest bin get a bin of their own, so a constant column that drops, or a day of only the values below it, has a PSI above 0 |
| `QuantileCheck` of a `DECIMAL` or `FLOAT` column ([#664](https://github.com/ottogroup/koality/issues/664)) | interpolated as DOUBLEs: the median of 2 and 3 is 2.5, not 2 |
| `MaxCheck`, `MinCheck` of a `FLOAT` column ([#924](https://github.com/ottogroup/koality/issues/924)) | the `DOUBLE` of its text, as it's compared: 29.62, not 29.6200008392334 |
| `AverageCheck` of a `DECIMAL` or `HUGEINT` column ([#666](https://github.com/ottogroup/koality/issues/666)) | the same with and without `aggregate_at_source` |
| `FreshnessCheck` ([#423](https://github.com/ottogroup/koality/issues/423), [#481](https://github.com/ottogroup/koality/issues/481), [#492](https://github.com/ottogroup/koality/issues/492)) | a text timestamp's offset or zone counts; the age is measured when the check runs, and for a past day to that day's end |
| a column that's an expression with an operator ([#871](https://github.com/ottogroup/koality/issues/871), [#915](https://github.com/ottogroup/koality/issues/915)) | read as one value: `NOT (id > 3)` or `a OR b` gave some checks a wrong value |
| checks under `SET integer_division = true` ([#675](https://github.com/ottogroup/koality/issues/675)) | shares and PSI are divided as DOUBLEs, not 0 or 1 |
| a table in MySQL, MariaDB or SQL Server without a `database_accessor` ([#891](https://github.com/ottogroup/koality/issues/891)) | computed in DuckDB on its rows, not by the database's collation (`'ab1'` and `'AB1'` were one value) |
| filters on MySQL, MariaDB, Postgres and SQL Server columns the extensions filter otherwise ([#702](https://github.com/ottogroup/koality/issues/702), [#704](https://github.com/ottogroup/koality/issues/704), [#706](https://github.com/ottogroup/koality/issues/706), [#885](https://github.com/ottogroup/koality/issues/885)) | select the rows DuckDB selects, e.g. `x = 0.1` of a `real` column |

## Configurations that are now refused

`koality validate` and `koality run` reject these before any check runs (exit code `2`), where 1.x ran; a `log_path`
only `koality run` and `koality validate --connect`:

| Configuration | 1.x | What to do |
|---|---|---|
| a `log_path` that is a directory or in a missing directory ([#556](https://github.com/ottogroup/koality/issues/556)) | ran, and failed with a traceback on the first failed check | a file in an existing directory |
| a key written twice in a mapping, e.g. a second `checks:` of a bundle ([#634](https://github.com/ottogroup/koality/issues/634)) | the last one kept, the first one's checks dropped | merge them |
| a bundle without `checks` ([#635](https://github.com/ottogroup/koality/issues/635)) | a bundle of no checks | `checks: []` for one meant to be empty |
| a `value_set` with a boolean and the number it equals, e.g. `[true, 1, 2]` ([#445](https://github.com/ottogroup/koality/issues/445)) | the set kept the first | drop one |
| a filter with `IN` or `NOT IN` and an empty list ([#785](https://github.com/ottogroup/koality/issues/785)) | missing data at every run | values, or no filter |
| an identifier filter with `operator: "!="` and no `column` ([#586](https://github.com/ottogroup/koality/issues/586)) | filtered nothing | a `column` |
| an alert `url` that isn't a URL ([#417](https://github.com/ottogroup/koality/issues/417)) | the checks ran, that alert failed | fix it; percent-encode `?`, `#` and `/` in a user or password |
| `IqrOutlierCheck` with an `iqr_factor` above 3 ([#444](https://github.com/ottogroup/koality/issues/444)) | flagged hardly any row | at most 3 (Tukey's far-out factor), which flags more rows than a larger one: raise the check's thresholds if needed |
| two checks measuring different values as the same metric of a table, column and identifier on the same `DATE`, e.g. one without a date filter next to one with `value: today` ([#463](https://github.com/ottogroup/koality/issues/463)) | both written under one name | a `metric_name` for one of them |
| a check reading a window of days (`RollingValuesInSetCheck`, `RelCountChangeCheck`, `IqrOutlierCheck`, `DriftCheck`) with a date filter of another operator than `=`, e.g. `>=` ([#520](https://github.com/ottogroup/koality/issues/520)) | the operator was replaced by the window, silently | `=`: the window ends on the filter's day |

Some configurations failed in 1.x when run and now fail when validated: a semicolon in a column
([#760](https://github.com/ottogroup/koality/issues/760)), a column with a `--` comment, which hid the rest of the
check's query ([#916](https://github.com/ottogroup/koality/issues/916)), a date filter with `LIKE`
([#547](https://github.com/ottogroup/koality/issues/547)) or a list of dates with `=`
([#424](https://github.com/ottogroup/koality/issues/424)).

## Result history

2.0 appends to the `result_table` and `keys_table` that 1.x wrote, in a DuckDB file, SQLite and the other databases:
their columns, order and types are the same. `log_path` with `log_mode: append` continues in the same format.
`adaptive_thresholds` and alerts with `changes: true` or `on: [recovered]` find 1.x's history on the first run (a
check that failed under 1.x and still fails isn't new; one that passes again has recovered), with the exceptions in
this section. Going back works too: 1.1.0 runs on tables that 2.0 wrote to, but for what this section has you
change: a renamed identifier column (1.1.0 writes the old one), renamed identifiers (1.1.0 writes the old names
again), and a `result_table` in SQLite, whose history 1.1.0 can't read for adaptive thresholds.

### Identifiers that changed

A check whose identifier changed starts a new history: its adaptive thresholds have only the configured thresholds
until `min_history` days of the new name are there, and alerts with `changes: true` take its first result as new.

| Filter | 1.x | 2.0 |
|---|---|---|
| identifier filter with `!=`, `<`, `<=`, `>`, `>=` ([#608](https://github.com/ottogroup/koality/issues/608)) | `shop=DE` (as `=`) | `shop!=DE`, `items>=3` |
| identifier filter with a list (`IN`, `NOT IN`) ([#608](https://github.com/ottogroup/koality/issues/608)) | `shop=['DE', 'AT']` | `shop IN (AT, DE)` (sorted, without duplicates) |
| identifier filter with `LIKE`, `NOT LIKE` ([#608](https://github.com/ottogroup/koality/issues/608)) | `shop=D%` | `shop LIKE D%` |
| `value: null` with `!=` ([#593](https://github.com/ottogroup/koality/issues/593)) | `shop=ALL` (every row) | `shop!=NULL` (the rows with a value) |
| an unquoted YAML date ([#432](https://github.com/ottogroup/koality/issues/432)) | `day=2024-01-10 00:00:00` | `day=2024-01-10` |
| an unquoted YAML timestamp ([#682](https://github.com/ottogroup/koality/issues/682)) | `ts=2024-03-20 12:00:00+00:00` | `ts=2024-03-20T12:00:00Z`, as written |
| two-table checks ([#610](https://github.com/ottogroup/koality/issues/610)) | the left table's filter, e.g. `ALL` if it only names the results | the filter that selects rows: the left table's, else the right table's; both (`shop_l=DE vs shop_r=AT`) if they select different rows |

With `identifier_format: filter_name` or `column_name`, the same without the column: `!=DE`, `IN (AT, DE)`
([details](identifier_filters.md#identifiers-of-other-operators)).

**What to do:** to keep a check's history, rename its rows once after the upgrade, by metric, table and column, as
another check may have the old name rightly (e.g. a check with `shop = 'DE'` next to one with `shop != 'DE'`). The
new identifier is in the run's JSON report (`--format json`, each check's `identifier`). In DuckDB:

```sql
UPDATE dqm_results SET IDENTIFIER = 'shop IN (AT, DE)'
WHERE IDENTIFIER = 'shop=[''DE'', ''AT'']' AND METRIC_NAME = 'row_count' AND "TABLE" = 'orders';
```

Rename only `IDENTIFIER` (or the identifier's column with `identifier_format: filter_name` or `column_name`), so that
`INSERT_TIMESTAMP` still tells 1.x's rows apart (see below). The rows of `keys_table` carry the identifier too, if
you join them.

### A quoted identifier column

With `identifier_format: column_name`, a quoted identifier column (`column: '"shop id"'`) named the `result_table`
and `keys_table` column with its quotes (`"SHOP ID"`, which BigQuery rejects); it's `SHOP_ID` now, unquoted as in a
metric name ([#420](https://github.com/ottogroup/koality/issues/420)). A run on the old table stops with an error
naming the missing column. Rename it, in DuckDB: `ALTER TABLE dqm_results RENAME COLUMN """SHOP ID""" TO SHOP_ID`
(and so in `keys_table`).

### Rounded values in the history

1.x wrote the values of `NullRatioCheck`, `MatchRateCheck`, `RelCountChangeCheck` and `FreshnessCheck` rounded to 3
decimals, and `DriftCheck`'s to 4 (see [above](#ratios-and-ages-arent-rounded)). Adaptive thresholds learned from such
a history (e.g. `0.0` every day) would fail unchanged data with 2.0's unrounded values (`0.0002`). So while a check's
window (28 days by default) has a value of 1.x, its thresholds from history are wider by that rounding: by 0.0005, a
`DriftCheck`'s by 0.00005. Once the last such value has left the window, they're those of the unrounded values alone
([#862](https://github.com/ottogroup/koality/issues/862)). Fixed thresholds aren't widened.

- 1.x's rows are recognized by their `INSERT_TIMESTAMP`: 1.x wrote microseconds, 2.0 writes whole milliseconds, also
  in `keys_table`, `schema_table` and the reports. A `result_table` whose column doesn't keep microseconds (one you
  created or copied yourself; koality creates it with them) gets no widening. In MySQL or MariaDB, run
  `ALTER TABLE ... MODIFY INSERT_TIMESTAMP datetime(6)` while 1.x still runs, and upgrade once 1.x has written its
  rows of a window (28 days by default) after it: the rows written before keep no microseconds, so they count as
  2.0's ([#905](https://github.com/ottogroup/koality/issues/905)). 1.x couldn't write a result with an open threshold to
  MySQL, so such checks start without history there.
- **`method: pct_change` on a small value:** a value that 1.x rounded to `0.0` (e.g. a NULL ratio of 0.0002) gave the
  thresholds 0 ± 0, widened during the window. Once 1.x's values have left it, the thresholds are the unrounded
  values' mean ± 50%, and such small values often vary by more than that (0.0001 one day, 0.0004 the next), so the
  check may start failing about 28 days after the upgrade. For such a check, prefer a fixed `upper_threshold`,
  `method: iqr`, or a larger `factor`.

### A `ReconciliationCheck`'s sign

A `ReconciliationCheck`'s relative difference divides by the left aggregate's absolute value: from a negative left
aggregate (e.g. a `SUM` of refunds), a right one below it was a positive difference
([#548](https://github.com/ottogroup/koality/issues/548)). Such a check's 1.x rows have the other sign, which its
adaptive thresholds learn from until they leave the window; use fixed thresholds meanwhile, or negate those rows'
`VALUE`.

## Output that tools read

| Output | 2.0 | Issue |
|---|---|---|
| `koality print --format json` | an open threshold is `1e999` (`-1e999`), not `null`, which koality rejects; Python and JavaScript read it as infinity, a strict parser (e.g. Go's) rejects it | [#436](https://github.com/ottogroup/koality/issues/436) |
| `koality explain --format json` | a non-finite filter value is a string (`"Infinity"`), not `Infinity` | [#439](https://github.com/ottogroup/koality/issues/439) |
| a query error's text in the log, `log_path`, `koality run`'s error, a check's `message` and `diagnostics.error` (JSON, JUnit and Markdown reports, alerts) | control characters escaped: a line break is the two characters `\n` | [#739](https://github.com/ottogroup/koality/issues/739) |
| a value of the data in a check's diagnostics (`rows`, `keys`) in the JSON report, JUnit report and a webhook | cut to its first 999 characters and `…` beyond 1,000 | [#896](https://github.com/ottogroup/koality/issues/896) |
| an alert's text | starts with a line per table with missing data (`No data in orders on 2024-01-10 for: shop=zz (1 check)`), then the other checks | [#564](https://github.com/ottogroup/koality/issues/564) |
| alerts | sent after the results and `log_path` are written, not before; a webhook's payload has the run's `insert_timestamp` and `koality_version` | [#647](https://github.com/ottogroup/koality/issues/647), [#566](https://github.com/ottogroup/koality/issues/566) |
| Slack, Teams, the Markdown report | Markdown in names and values of the data is escaped, mentions (`@team`, `#1`) broken with a zero-width space | [#562](https://github.com/ottogroup/koality/issues/562), [#672](https://github.com/ottogroup/koality/issues/672) |
| the report of a run that stopped after some results | says so: JSON `error` and `stopped_on`, a JUnit suite `koality run` with an `<error>`, a Markdown 💥 headline | [#648](https://github.com/ottogroup/koality/issues/648) |
| `INSERT_TIMESTAMP`, the reports' `insert_timestamp` | whole milliseconds | [#862](https://github.com/ottogroup/koality/issues/862) |
| plain `koality validate` (without `--connect`), `koality print` and `koality explain` (without `--connect`) with a `database_setup` variable that `-dsv` doesn't give | a warning and exit code `0`, not `2`, as they don't run `database_setup`; `validate --connect` and `run` still exit with `2` | [#884](https://github.com/ottogroup/koality/issues/884), [#916](https://github.com/ottogroup/koality/issues/916) |
| the progress bar | only if stderr is a terminal; `--progress` shows it anyway | [#692](https://github.com/ottogroup/koality/issues/692) |
| `koality init`, `koality print` (YAML) | non-ASCII text as it is (`Größe`), and dates in full, not as YAML anchors | [#577](https://github.com/ottogroup/koality/issues/577), [#637](https://github.com/ottogroup/koality/issues/637) |
| an error that stops the run | its traceback only with `koality run -v` | [#655](https://github.com/ottogroup/koality/issues/655) |
| `koality run` stopped by SIGTERM (e.g. `docker stop`) | interrupts the query, writes `INTERRUPTED` to `log_path` and exits with 143 | [#563](https://github.com/ottogroup/koality/issues/563) |

The JSON report and `koality print` otherwise only gained keys.

## Python API

| 1.x | 2.0 | Issue |
|---|---|---|
| `CheckExecutor(config, send_alert=False)`: an unknown keyword was ignored (the alerts were sent) | a `TypeError`; the `kwargs` attribute is gone | [#695](https://github.com/ottogroup/koality/issues/695) |
| `check.check(con)` of a check with a `database_accessor` (or `left_accessor`/`right_accessor`) read the connection's table of that name | a `KoalityError`: run it through `CheckExecutor`, which fetches the accessor's data, or create the check with `database_accessor=""` for a table of the connection | [#689](https://github.com/ottogroup/koality/issues/689) |
| importing `koality.executor` configured the root logger (`logging.basicConfig`) | only the CLI configures logging: an application sees koality's INFO lines after its own `logging.basicConfig(level=logging.INFO)`; `verbose` queries are logged at DEBUG on `koality.executor` | [#555](https://github.com/ottogroup/koality/issues/555) |
| `koality.explain.CHECK_MAP` | gone: `koality.executor.CHECK_MAP` | [#867](https://github.com/ottogroup/koality/issues/867) |
| `koality.checks.ValuesInSetCheck(...)` | gone: `ValueSetCheck(..., direction="values_in_set")`, of the same metric name ([above](#removed-valuesinsetcheck)) | [#452](https://github.com/ottogroup/koality/issues/452), [#964](https://github.com/ottogroup/koality/issues/964) |
| `RollingValuesInSetCheck` was a `ValuesInSetCheck` | a `ValueSetCheck`: `isinstance(check, ValueSetCheck)` finds both | [#452](https://github.com/ottogroup/koality/issues/452) |
| `CustomSqlCheck.TRAILING_SEMICOLONS` | gone: `koality.checks.strip_trailing_semicolons(sql)` | [#426](https://github.com/ottogroup/koality/issues/426) |
| `Config.model_dump_json()` wrote an open threshold as `null` | `"Infinity"` (`"-Infinity"`), so that it reads back; other infinite values as `Infinity` | [#690](https://github.com/ottogroup/koality/issues/690), [#722](https://github.com/ottogroup/koality/issues/722) |
| a third party's `Backend.read_results` zipping its own SELECT with `koality.backends.base.HISTORY_COLUMNS` | `HISTORY_COLUMNS` has `RESULT` before `INSERT_TIMESTAMP`: select it too | [#558](https://github.com/ottogroup/koality/issues/558) |
| a third party's `Backend.write_keys` got a list | a `Sequence` (it may be a lazy one) | [#694](https://github.com/ottogroup/koality/issues/694) |

The documented calls (`Config.from_yaml`, `CheckExecutor(config, duckdb_client=..., send_alerts=..., writes_log=...)`,
`run()`, `check_failed`, `check_errored`, `check_warned`, `get_failed_checks_msg()`, `koality.report.render`, checks
created with an empty `database_accessor`) return the same. The errors they raise are of new types in
`koality.exceptions`, each a subclass of the type raised before, so an `except` of the old type still catches it
([#693](https://github.com/ottogroup/koality/issues/693)). A third party's `Backend` with only `table_ref`, `query`
and `write_results` still runs.

## What stays the same

- The CLI: every option of 1.x is there; `-o` in every form 1.x's docs show, `-dsv`, `--exit-zero`, `--format` and
  the commands `run`, `validate`, `print`, `explain`, `init`, `setup` and `schema` keep their exit codes, but for a
  missing `-dsv` variable ([above](#output-that-tools-read)).
- Slack, Teams and webhook payloads, but for the points [above](#output-that-tools-read).
- `result_table`, `keys_table` and `log_path`: [the same columns and format](#result-history).
- A `result_table` in SQLite: 1.x couldn't read its history for adaptive thresholds
  ([#545](https://github.com/ottogroup/koality/issues/545)); 2.0 reads 1.x's rows.
- Packaging: Python 3.12 or newer, the same dependency ranges, the `koality` command; the package now ships
  `py.typed`, so type checkers read its annotations ([#536](https://github.com/ottogroup/koality/issues/536)).
