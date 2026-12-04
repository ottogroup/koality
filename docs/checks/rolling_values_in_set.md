# RollingValuesInSetCheck

Like the [`ValuesInSetCheck`](values_in_set.md), over the checked day and the 14 days before it.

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
      - check_type: RollingValuesInSetCheck
        table: orders
        check_column: payment_method
        value_set: [card, invoice, paypal]
        lower_threshold: 0.99
```

## Options

| Option | Required | Meaning |
|---|---|---|
| `check_column` | yes | the column whose values are compared |
| `value_set` | yes | the allowed values |
| a filter with `type: date` | yes | the checked day; the window is the 14 days before it and the day |

Plus the [options every check has](index.md#options-of-every-check).

## Value

Rows whose value is in the set ÷ all rows of the window, between 0 and 1. Named `<column>_rolling_values_in_set_ratio`. The check passes if `lower_threshold <= value <= upper_threshold`.

## Generated SQL

The query koality runs for the example above, on the rows it fetched for the window (see `koality explain`):

```sql
SELECT
    AVG(IF(payment_method IN ('card', 'invoice', 'paypal'), 1, 0)) AS payment_method_rolling_values_in_set_ratio
FROM
    "orders"
WHERE
    CAST(order_date AS DATE) BETWEEN (DATE '2024-01-31' - INTERVAL 14 DAY) AND DATE '2024-01-31'
```

## Pitfalls

- Without a date filter, the check is a configuration error.
- The window is fixed at 14 days; the fetched data covers it, so the run reads 15 days of rows.
