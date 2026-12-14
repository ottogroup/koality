-- query
SELECT
            AVG(amount * 1e0) AS amount_avg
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
AVG(amount * 1e0)

-- source aggregate (bigquery)
AVG(amount * 1e0)

-- source aggregate (snowflake)
AVG(amount * CAST(1 AS DOUBLE))
