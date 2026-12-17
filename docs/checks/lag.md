# LagCheck

A quantile of the time between two timestamps of each row, e.g. from an event to its row being loaded, shipped or
processed. Where a [`FreshnessCheck`](freshness.md) only sees the newest row, this check sees a part of the data
arriving hours late.

```yaml
defaults:
  filters:
    partition_date:
      column: event_date
      value: "2024-01-31"   # e.g. yesterday in a daily run
      type: date
check_bundles:
  - name: events
    checks:
      - check_type: LagCheck
        table: events
        start_column: event_time
        end_column: loaded_at
        quantile: 0.95
        unit: minutes
        upper_threshold: 30   # 95% of the day's events loaded within 30 minutes
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `start_column` | yes | a timestamp or date column the lag starts at, e.g. the event's time |
| `end_column` | yes | a timestamp or date column the lag ends at, e.g. the time the row was loaded |
| `quantile` | yes | from 0 to 1, e.g. 0.5 for the median or 0.95 for the 95th percentile; not taken from the defaults (a `QuantileCheck`'s) |
| `unit` | yes | the unit of the value and the thresholds: `minutes`, `hours` or `days`; not taken from the defaults (a `FreshnessCheck`'s) |

Plus the [options every check has](index.md#options-of-every-check), except `check_column`: the results show the
two columns as the check's column (`event_time, loaded_at`).

## Value

`QUANTILE_CONT(end_column − start_column, quantile)` in `unit` over the day's rows, interpolated between the two
nearest lags; rows with a NULL in either column are left out. It isn't rounded, so a second over an
`upper_threshold` fails it in any unit ([#643](https://github.com/ottogroup/koality/issues/643)). Named
`<start_column>_<end_column>_lag_quantile_<quantile>_<unit>`, e.g. `event_time_loaded_at_lag_quantile_0_95_minutes`.
The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the checked day (see `koality explain`).
Each timestamp is read as microseconds since 1970 in UTC, whatever its type (see the time zones below):

```sql
SELECT
    QUANTILE_CONT((
        CAST(CASE
            WHEN typeof(loaded_at) IN ('TIMESTAMP WITH TIME ZONE', 'TIMESTAMPTZ_NS') THEN epoch_us(CAST(loaded_at AS TIMESTAMPTZ))
            WHEN regexp_matches(typeof(loaded_at), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(loaded_at AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN epoch_us(CAST(regexp_replace(upper(trim(CAST(loaded_at AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ))
            ELSE epoch_us(CAST(loaded_at AS TIMESTAMP))
        END AS HUGEINT)
        -
        CASE
            WHEN typeof(event_time) IN ('TIMESTAMP WITH TIME ZONE', 'TIMESTAMPTZ_NS') THEN epoch_us(CAST(event_time AS TIMESTAMPTZ))
            WHEN regexp_matches(typeof(event_time), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(event_time AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN epoch_us(CAST(regexp_replace(upper(trim(CAST(event_time AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ))
            ELSE epoch_us(CAST(event_time AS TIMESTAMP))
        END
    ), 0.95) / 60000000 AS event_time_loaded_at_lag_quantile_0_95_minutes
FROM
    "events"
WHERE
    CAST(event_date AS DATE) = DATE '2024-01-31'
```

## Pitfalls

- **Time zones:** a timestamp without a time zone is read as UTC (or in the config's
  [`time_zone`](../configuration.md#time_zone)), so a column in local time is otherwise off by its offset
  from the other column if that one is in UTC (or has a zone); a `TIMESTAMPTZ` is the instant it is, in any session
  time zone. A text column (e.g. SQLite's, in a table DuckDB created there) gives text, read as a timestamp in UTC, or in its time zone
  if it has one after the time: an offset (`+02:00`, `-0500`, `Z`) or a name (`Europe/Berlin`, `UTC`). Text that
  isn't a timestamp, or with a zone DuckDB doesn't know (e.g. the abbreviations `CEST` or `PDT`, or a 12-hour time's
  `PM`), errors, and so do epoch numbers.
- **Dates:** a `DATE` counts from the start of its day, so a lag from a date to a timestamp includes the time of day.
- **Negative lags:** an end before its start is a negative lag, which lowers the quantile instead of failing; add a
  `lower_threshold` (e.g. 0 with `quantile: 0`), or a [`ConditionCheck`](condition.md) of
  `loaded_at >= event_time`, to catch them.
- **No lags:** a row with a NULL or an infinite timestamp (`infinity`, e.g. for "not loaded yet") in either column is
  left out; if every row of the day is, the quantile is NULL, and the check fails.
- **Rows not loaded yet** aren't in the table, so the latest ones don't count: with a date filter on the event's day
  (e.g. `event_date`), check a day once its late rows can have arrived (e.g. yesterday's), and a rerun of the day may
  give a larger lag. A [`FreshnessCheck`](freshness.md) catches a load that stopped.
- Not computed at the source with `aggregate_at_source`: the rows of the two columns are fetched.
