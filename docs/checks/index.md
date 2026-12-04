# Checks

Each check computes one value from a table's rows, e.g. the share of NULLs in a column, and passes if the value is
within its thresholds. A page per check shows an example, its options, how its value is computed, the SQL koality
generates for the example and the pitfalls to know.

| Check | Value |
|---|---|
| [`CountCheck`](count.md) | the number of rows, values or distinct values |
| [`NullRatioCheck`](null_ratio.md) | the share of NULL values |
| [`RegexMatchCheck`](regex_match.md) | the share of values matching a regular expression |
| [`ValuesInSetCheck`](values_in_set.md) | the share of values in a set of allowed values |
| [`RollingValuesInSetCheck`](rolling_values_in_set.md) | the same, over the checked day and the 14 days before it |
| [`DuplicateCheck`](duplicate.md) | the number of repeated values |
| [`AverageCheck`](average.md) | the average of a column |
| [`MaxCheck`](max.md), [`MinCheck`](min.md) | the largest, the smallest value of a column |
| [`OccurrenceCheck`](occurrence.md) | how often the most (or least) frequent value occurs |
| [`MatchRateCheck`](matchrate.md) | the share of a table's rows with a match in another table |
| [`RelCountChangeCheck`](rel_count_change.md) | the change of the day's count from the average of the days before |
| [`IqrOutlierCheck`](iqr_outlier.md) | the day's value, with thresholds from the interquartile range of the days before |

## How a check runs

1. **The rows:** the check's [filters](../configuration.md#filtering) select the rows, typically one day's
   (a filter with `type: date`).
2. **Missing data:** if there are none, the check fails as `data_exists`, without computing its value. A table that
   doesn't exist stops the run with an error (exit code 2).
3. **The value:** otherwise its query computes the value (`koality explain` shows the query).
4. **The result:** the check passes (`SUCCESS`) if `lower_threshold <= value <= upper_threshold`, and fails (`FAIL`)
   otherwise, also if the value is NULL. A query that errors gives `ERROR`.
5. **Diagnostics:** a failed check of most types runs one more query to show what made it fail, e.g. the values
   that aren't in the set, which its failure message lists ([diagnostics](../results.md#diagnostics)).

A check with `monitor_only: true` records its value as `MONITOR_ONLY` without comparing it. Missing data still fails
it. The [results](../results.md) page describes the results and how they set `koality run`'s exit code.

## Options of every check

| Option | Default | Meaning |
|---|---|---|
| `check_type` | | which check, e.g. `NullRatioCheck` |
| `table` | | the table to check, in the `database_accessor` database (`MatchRateCheck` has `left_table` and `right_table`) |
| `check_column` | | the column to check (`"*"` for row counts) |
| `filters` | | the filters selecting the rows; see [Filtering](../configuration.md#filtering) |
| `lower_threshold` | no lower bound | the smallest passing value |
| `upper_threshold` | no upper bound | the largest passing value |
| `monitor_only` | `false` | record the value without failing the run |
| `extra_info` | | text appended to the failure message |
| `date_info` | | text shown after the date in the failure message |
| `diagnostics` | enabled, 10 values | what a failed check reports; `false` turns it off ([diagnostics](../results.md#diagnostics)) |

Every option can also be set in the global `defaults` or a bundle's `defaults`, and the check inherits it from there
(see [Check Bundles](../configuration.md#check-bundles)).
