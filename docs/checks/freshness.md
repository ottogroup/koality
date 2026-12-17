# FreshnessCheck

How long ago a table's latest data arrived: the time since the newest value of a timestamp (or date) column. It
fails when a load stops, also when the checked day has no rows at all, where other checks only report missing data.

```yaml
defaults:
  filters:
    partition_date:
      column: order_date
      value: "2024-01-31"   # e.g. yesterday in a daily run
      type: date
check_bundles:
  - name: orders
    checks:
      - check_type: FreshnessCheck
        table: orders
        check_column: updated_at
        unit: hours
        upper_threshold: 24   # the latest row at most a day before the end of 2024-01-31
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | a timestamp or date column, e.g. the time a row was loaded |
| `unit` | yes | the unit of the value and the thresholds: `minutes`, `hours` or `days` |
| `reference` | no | what the age is measured to: `date` (default), the end of the date filter's day, or `now`, the time of the run |

Plus the [options every check has](index.md#options-of-every-check).

## Value

The time from `MAX(column)` to the reference: with `reference: date` and a date filter, the end of the date filter's
day (or now, while that day lasts, e.g. for `value: today`), and only rows up to that day count, by the column and
by the date filter's column, so a run for an earlier day (e.g. a backfill) gives that day's age; with
`reference: now` or without a date filter, the time the check runs (UTC). A run for a past day
(`create_checks(config, day=...)`) measures that to the end of its day, and only rows up to it count
([#492](https://github.com/ottogroup/koality/issues/492)). It isn't rounded, so a second over an `upper_threshold`
fails it in any unit ([#643](https://github.com/ottogroup/koality/issues/643)). Named `<column>_freshness_<unit>`.
The check passes if `lower_threshold <= value <= upper_threshold`.

The date filter doesn't select the day's rows (the latest one may be older than the checked day), it only bounds them;
the other filters, e.g. an identifier filter, select them. koality computes the latest value once per run (checks of
the same table, column, filters and day share it): with a `database_accessor`, it fetches only that value from the source, not
the table's rows (`koality explain` shows that query); without one, it computes it in DuckDB.

## Generated SQL

The query of the example above, as `koality explain` shows it without a `database_accessor`; in a run, it reads the
latest value koality computed once instead of the subquery:

```sql
SELECT
    (CAST(epoch_us(TIMESTAMP '2024-02-01 00:00:00') AS HUGEINT) - epoch_us(latest)) * 1e0 / 3600000000 AS updated_at_freshness_hours
FROM
    (
        SELECT
            MAX(updated_at) AS latest
        FROM
            "orders"
        WHERE
            CASE WHEN typeof(updated_at) = 'TIMESTAMP WITH TIME ZONE' THEN TRY_CAST(updated_at AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-02-01 00:00:00+00' WHEN typeof(updated_at) = 'TIMESTAMPTZ_NS' THEN TRY_CAST(updated_at AS TIMESTAMPTZ_NS) < TIMESTAMPTZ '2024-02-01 00:00:00+00' WHEN regexp_matches(typeof(updated_at), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(updated_at AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN COALESCE(TRY_CAST(regexp_replace(upper(trim(CAST(updated_at AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-02-01 00:00:00+00', CAST(updated_at AS DATE) <= DATE '2024-01-31') ELSE CAST(updated_at AS DATE) <= DATE '2024-01-31' END
        AND CASE WHEN typeof(order_date) = 'TIMESTAMP WITH TIME ZONE' THEN TRY_CAST(order_date AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-02-01 00:00:00+00' WHEN typeof(order_date) = 'TIMESTAMPTZ_NS' THEN TRY_CAST(order_date AS TIMESTAMPTZ_NS) < TIMESTAMPTZ '2024-02-01 00:00:00+00' WHEN regexp_matches(typeof(order_date), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(order_date AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN COALESCE(TRY_CAST(regexp_replace(upper(trim(CAST(order_date AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-02-01 00:00:00+00', CAST(order_date AS DATE) <= DATE '2024-01-31') ELSE CAST(order_date AS DATE) <= DATE '2024-01-31' END
    ) AS latest_value
```

## Pitfalls

- **Time zones:** a timestamp without a time zone is read as UTC (or in the config's
  [`time_zone`](../configuration.md#time_zone), which is also the zone of the day's end), so a column in local time
  is otherwise off by its offset;
  a `TIMESTAMPTZ` is compared as the instant it is, and so is a text timestamp with a time zone after its time, as a
  [LagCheck](lag.md) reads it: an offset (`2024-01-09T08:00:00+02:00`, `08:00:00 -0500`, `Z`) or a name
  (`2024-01-09 08:00:00 Europe/Berlin`), read through DuckDB; a source with its own SQL, e.g. BigQuery, cuts and reads
  text by its written date and time. A zone DuckDB doesn't know (e.g. the abbreviations `CEST` or `PDT`, or a 12-hour
  time's `AM` or `PM`) is the check's error in the latest value; in another row, its written date cuts it. Only this
  check and a LagCheck read a text's zone: other checks' date filters take its written date. Their day of a
  `TIMESTAMPTZ` follows the DuckDB session's time zone, UTC in koality's own connection; a `SET TimeZone` in
  `database_setup`, or a connection of your own passed to `CheckExecutor`, changes it.
- **Partitioned sources:** the rows are bounded by the date filter's column, which a partitioned table (e.g. BigQuery
  with `require_partition_filter`) needs; all earlier partitions are still read. `reference: now` has no such bound.
- **Rows from the future:** with `reference: now` or without a date filter, a latest value more than a day in the future
  (a placeholder like `2099-01-01`) is an `ERROR`: its negative age is below any `upper_threshold`, however old the
  other rows are ([#865](https://github.com/ottogroup/koality/issues/865)). Leave such rows out with a filter, e.g.
  `loaded: {column: loaded_at, operator: "<=", value: tomorrow, parse_as_date: true}`, or if the column may be in the
  future (e.g. a planned date), say so with a `lower_threshold` or a negative `upper_threshold`, which then judge the
  age. Up to a day ahead is a negative age that passes, as of a clock a little off, or a local time read as UTC, and
  so is a later time of the day with a date filter of today; with `lower_threshold: 0`, it fails.
- **Times of day:** a `TIME` or `INTERVAL` column has no day, so no age: an `ERROR`.
- **Dates:** a `DATE` counts from the start of its day, so data of the checked day is 24 hours old at its end; use
  `unit: days` and e.g. `upper_threshold: 1`.
- **No data at all:** a table without any value up to the checked day fails as missing data (`data_exists`), not with
  a value.
- **`reference: now`:** the value changes with the time of the run, so a re-run gives a different result. "Now" is
  when the check runs, after its latest value was fetched, so a row loaded meanwhile doesn't have a negative age
  ([#492](https://github.com/ottogroup/koality/issues/492)). A run that starts before midnight UTC and creates its
  checks after it counts as one for a past day.
- **Text timestamps:** a text column (e.g. SQLite's, in a table DuckDB created there) gives text; the latest is the text that sorts last,
  so timestamps stored as text must be ISO formatted (`2024-01-09 08:00:00`), in one time zone (with several, the
  latest text isn't always the latest instant). Epoch numbers aren't supported.
- **The date filter's operator** is ignored: the rows up to its day count, whatever the operator.
- **SQL Server** compares text by a collation: with a filter on a text value, the rows it selects there are fetched
  (of every day up to the checked one) and the latest value is found in DuckDB
  ([#506](https://github.com/ottogroup/koality/issues/506)).
