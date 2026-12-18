# DriftCheck

How much a column's distribution on the checked day differs from the days before it, e.g. a shift in payment
methods or in order values that other checks miss, because the count, the NULLs and the range still look normal.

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
      - check_type: DriftCheck
        table: orders
        check_column: payment_method
        reference_days: 28
        method: psi
        upper_threshold: 0.2   # PSI: below 0.1 is commonly read as stable, above 0.25 as a significant shift
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose distribution is compared |
| `reference_days` | yes | how many days before the checked day are the reference |
| `method` | yes | `psi`, the Population Stability Index, or `ks`, the Kolmogorov-Smirnov statistic |
| `bins` | no | with `psi`, the number of quantile bins of a numeric, date or time column (2 to 1000); without, each value is a category |
| a filter with `type: date` | yes | the checked day |

Plus the [options every check has](index.md#options-of-every-check).

## Value

The checked day's values are compared with those of the `reference_days` days before it; NULLs don't count, and the
other filters (e.g. an identifier filter) apply to both. Without values on the reference days, or on the checked day
(its rows all NULL), the value is NULL and the check fails, also with `missing_data: pass`: a day with rows isn't
missing data ([#886](https://github.com/ottogroup/koality/issues/886)). The value isn't rounded, so a drift just above an
`upper_threshold` fails it ([#643](https://github.com/ottogroup/koality/issues/643)). Named `<column>_psi`,
`<column>_psi_<bins>_bins` or `<column>_ks`. The check passes if `lower_threshold <= value <= upper_threshold`.

- **`psi`:** `SUM((actual - expected) * LN(actual / expected))` over the categories, where `actual` is a category's
  share of the checked day's values and `expected` its share of the reference days'. A share below 0.0001 (e.g. 0)
  counts as 0.0001, so a value new on the checked day (or gone from it) adds a large term. With `bins`, the categories
  are bins between the reference days' quantiles (e.g. with `bins: 10`, deciles), for a numeric, date or time
  column; a value is in the bin above the edges below it. An edge's position among the reference days' `n` values,
  `(n - 1) * i / bins`, is computed in integers: a whole one is the value there exactly, another a number's
  interpolation between the two values around it (a date's or time's, DuckDB's `QUANTILE_CONT`)
  ([#703](https://github.com/ottogroup/koality/issues/703)). 0 means the same shares.

  If one repeated value alone fills the lowest bin (the largest value in it is at least `1 / bins` of the reference
  days' values, e.g. of a constant or a column that is mostly 0), the values below it are a bin of their own, as the
  values above a frequent largest edge are: they would hide in the frequent value's share, so that a constant column
  that drops, or a day of only the rare values below a frequent one, had a PSI of 0
  ([#863](https://github.com/ottogroup/koality/issues/863), [#872](https://github.com/ottogroup/koality/issues/872)).
  As any bin, theirs drifts when a day has none of them: by about 0.31 if they're 5% of the reference days' values
  (0.11 for 2%), which a small day may miss by chance. And with `bins: 2`, a frequent value in the middle (e.g. half
  the values are 10, the others from 0 to 20) is a bin between the values below and above it, so a day on which it's
  spread out (e.g. each value shifted by up to 5) drifts: 4.9, not 0.08 as when it shared its bin with the values
  below it.

  A repeated value with less than `1 / bins` of the reference days' values has no bin of its own, but its ties can
  pull the lowest edge onto it: the lowest bin then holds the values below it and all its rows, up to about twice a
  bin's share, and a day on which the values below it move onto it has a PSI of 0: e.g. with `bins: 10` and the
  reference days' values 1 to 9, 2 to 9 rows of 10 and 11 to 90, a day of the same values with 1 to 9 as 10
  ([#934](https://github.com/ottogroup/koality/issues/934)). Such a shift is caught by `method: ks` (about 0.1 here,
  the share of values that moved, so an `upper_threshold` below it fails, e.g. 0.05), by no `bins` for a column of few
  distinct values (PSI 0.48 to 0.63), or by `bins` enough for a bin's share to be less than that of the values below
  the repeated one (here `bins: 11`, as they're 9 of 91 to 98 values: PSI 0.69 to 0.76); both PSIs fail an
  `upper_threshold: 0.2`.
- **`ks`:** the largest difference between the two cumulative distributions, from 0 (the same) to 1 (no overlap), for
  a column whose values are ordered (numbers, dates). It measures how far apart the distributions are, not how
  significant the difference is.

A failed `psi` check without `bins` lists the values whose share changed the most, with their share and reference
share ([diagnostics](../results.md#diagnostics)).

## Generated SQL

The query koality runs for the example above:

```sql
WITH
    days AS (
        SELECT
            CAST(order_date AS DATE) = DATE '2024-01-31' AS is_current,
            payment_method AS value
        FROM
            "orders"
        WHERE
            CAST(order_date AS DATE) BETWEEN DATE '2024-01-31' - INTERVAL 28 DAY AND DATE '2024-01-31'
        AND payment_method IS NOT NULL
    ),
    counts AS (
        SELECT
            NULLIF(COUNT(*) FILTER (WHERE is_current), 0) AS current_rows,
            NULLIF(COUNT(*) FILTER (WHERE NOT is_current), 0) AS reference_rows
        FROM
            days
    ),
    shares AS (
        SELECT
            value,
            IF(ANY_VALUE(current_rows) IS NULL, NULL, GREATEST(COUNT(*) FILTER (WHERE is_current) * 1e0 / ANY_VALUE(current_rows), 0.0001)) AS actual,
            IF(ANY_VALUE(reference_rows) IS NULL, NULL, GREATEST(COUNT(*) FILTER (WHERE NOT is_current) * 1e0 / ANY_VALUE(reference_rows), 0.0001)) AS expected
        FROM
            days, counts
        GROUP BY
            value
    )
SELECT
    SUM((actual - expected) * LN(actual / expected)) AS payment_method_psi
FROM
    shares
```

## Pitfalls

- **No reference data:** without values on the reference days (e.g. a new table), the value is NULL and the check
  fails; use `monitor_only: true` for the first days.
- **Weekly patterns:** a day compared with the days before it differs by the day of the week; a `reference_days` of a
  multiple of 7 averages that out, but a weekend still differs from the weekdays.
- **Many categories:** with an ID-like column, most values are new each day, so the PSI is always large; check such
  columns with `bins` (numbers) or not at all.
- **Small days:** with few rows on the checked day, the shares vary a lot by chance; the thresholds have to allow for
  that.
- **Bins with frequent values:** quantiles that are equal (e.g. a column that is mostly 0) make one bin, so there can
  be fewer than `bins` bins.
- **Bins of text:** a column without quantiles (e.g. `VARCHAR` or `BOOLEAN`) can't be binned: the check is an `ERROR`
  saying the column's type; without `bins`, each value is a category.
- **Numbers stored as text:** `ks` of a text column compares its values in the order of their text. If that isn't the
  order of the numbers among them (`'9'` is above `'100'`), the check is an `ERROR`: set `cast: DOUBLE`. ISO dates or
  numbers of one length are in order. `koality validate --connect` can't report it, as it reads no rows
  ([#837](https://github.com/ottogroup/koality/issues/837)).
- **Fetching:** with a `database_accessor`, the rows of the reference days are fetched too.
