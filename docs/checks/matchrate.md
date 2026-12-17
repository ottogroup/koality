# MatchRateCheck

The share of a table's rows that have a match in another table.

```yaml
check_bundles:
  - name: orders
    checks:
      - check_type: MatchRateCheck
        left_table: orders
        right_table: customers
        check_column: customer_id   # names the result
        join_columns: [customer_id]
        lower_threshold: 0.99
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `left_table` | yes | the table whose rows are matched |
| `right_table` | yes | the table they are matched against |
| `check_column` | yes | names the result (`customer_id_matchrate`), e.g. a join column; it isn't read |
| `join_columns` | yes¹ | the columns both tables are joined on |
| `join_columns_left`, `join_columns_right` | yes¹ | the join columns per table, if they differ |
| `filters_left`, `filters_right` | no | filters for one table only, on top of `filters` |

¹ Either `join_columns`, or both `join_columns_left` and `join_columns_right`.

Plus the [options every check has](index.md#options-of-every-check).

## Value

Left rows with a matching right row ÷ all left rows, between 0 and 1. Named `<column>_matchrate`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched (see `koality explain`):

```sql
WITH
    righty AS (
        SELECT DISTINCT
            customer_id AS koality_join_0,
            TRUE AS in_right_table
        FROM
            "customers"
    ),
    lefty AS (
        SELECT
            *
        FROM
            "orders"
    )
SELECT
    CASE
        WHEN COUNT(*) = 0 THEN 0.0
        ELSE COUNTIF(righty.in_right_table IS TRUE) * 1e0 / COUNT(*)
    END AS customer_id_matchrate
FROM
    lefty
LEFT JOIN
    righty
ON
    lefty.customer_id = righty.koality_join_0
```

## Pitfalls

- Join columns of different types match by value, by the rule for
  [a value and a column of another type](../configuration.md#comparing-a-value-with-a-column-of-another-type): text
  `'10'` matches 10, `'10.4'` doesn't.
- Both tables need only the join and filter columns: `check_column` names the result, so it needn't be a column.
- The shared `filters` apply to both tables: a filter on a column only one table has belongs in `filters_left` or `filters_right`. A filter there merges into the shared one of its name key by key, so e.g. `filters_left: {partition_date: {value: "2024-01-30"}}` keeps its `column` and `type`; each table has one date and one identifier filter at most.
- A dimension table without a date column can't take the date filter: give the left table's date filter in `filters_left`. The result's `DATE` (and a missing-data message) is the left table's checked day (its date filter with a `value`, from `filters` or `filters_left`, which overrides it), else the right table's; its identifier comes from the table whose identifier filter selects rows (the left one's first, not a filter that only names the results), or from both if they select other rows (`shop_l=DE vs shop_r=AT`, see [two-table checks](../identifier_filters.md#two-table-checks)).
