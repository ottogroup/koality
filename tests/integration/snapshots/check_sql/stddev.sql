-- query
SELECT
            STDDEV_SAMP(amount) AS amount_stddev
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- source aggregate (duckdb)
STDDEV_SAMP(amount * 1e0)

-- source aggregate (bigquery)
STDDEV_SAMP(amount * 1e0)

-- source aggregate (snowflake)
STDDEV_SAMP(amount * CAST(1 AS DOUBLE))
