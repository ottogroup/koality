# DateGapCheck

The number of days in a window without rows. Every other check looks at the checked day (or compares it with the
days before), so a hole further back, from a failed backfill, a reload that dropped a partition or a day that was never
loaded, isn't noticed once its day has passed.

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
      - check_type: DateGapCheck
        table: orders
        window_days: 90     # the checked day and the 89 days before it
        upper_threshold: 0  # no day without rows
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `window_days` | yes | the days of the window, the checked day included (1 to 3660) |
| `min_rows` | no (1) | the rows a day needs: a day with fewer is a gap too |
| a filter with `type: date` | yes | the checked day, the window's last; its column is the one whose days are checked |

Plus the [options every check has](index.md#options-of-every-check), except `check_column`: the check checks the date
filter's column.

## Value

The days of the window (the checked day and the `window_days` - 1 days before it) with fewer than `min_rows` rows for
the other filters, e.g. an identifier filter. Named `<date column>_gap_days`. The check passes if
`lower_threshold <= value <= upper_threshold`. A failed check lists the days, the earliest first (with `min_rows`
above 1, with their rows).

koality reads only the rows per day (`COUNT(*) ... GROUP BY` the day), once per run for checks of the same table,
filters and window: with a `database_accessor`, it fetches them from the source, not the window's rows (`koality
explain` shows that query); without one, it computes them in DuckDB.

## Generated SQL

The query of the example above, as `koality explain` shows it without a `database_accessor`; in a run, it reads the
rows per day koality computed once instead of the subquery:

```sql
SELECT
    COUNT(*) AS order_date_gap_days
FROM
    (
        SELECT
            CAST(window_days.day AS DATE) AS day,
            COALESCE(counts.koality_rows, 0) AS count
        FROM
            generate_series(DATE '2023-11-03', DATE '2024-01-31', INTERVAL 1 DAY) AS window_days(day)
        LEFT JOIN (
            SELECT
                CAST(order_date AS DATE) AS koality_day,
                COUNT(*) AS koality_rows
            FROM
                "orders"
            WHERE
                CAST(order_date AS DATE) BETWEEN DATE '2023-11-03' AND DATE '2024-01-31'
            GROUP BY
                CAST(order_date AS DATE)
        ) AS counts ON CAST(counts.koality_day AS DATE) = CAST(window_days.day AS DATE)
        WHERE
            COALESCE(counts.koality_rows, 0) < 1
    ) AS gaps
```

## Pitfalls

- Without a date filter, the check is a configuration error (`koality validate` reports it; in Python, `create_checks`
  and `executor.run()` raise a `KoalityError`, while `Config` accepts it), and so is a date filter of several days (an
  operator other than `=`): the window ends on its day ([#520](https://github.com/ottogroup/koality/issues/520)).
- A window without any rows isn't missing data (`data_exists`): all its days are gaps.
- A table that starts within the window (e.g. a new one) has gaps before its first day: shorten `window_days`.
- Days without rows on purpose (e.g. weekends of a business-day feed) are gaps too: allow them with
  `upper_threshold`.
- The value's name doesn't include `window_days`: two DateGapChecks of a table with different windows need a
  `metric_name` each.
