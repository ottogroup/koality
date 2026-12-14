-- query
SELECT
            COUNT(DISTINCT shop) * 1e0 / NULLIF(COUNT(shop), 0) AS shop_distinct_ratio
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
COUNT(DISTINCT shop) * 1e0 / NULLIF(COUNT(shop), 0)

-- source aggregate (bigquery)
COUNT(DISTINCT shop) * 1e0 / NULLIF(COUNT(shop), 0)

-- source aggregate (snowflake)
COUNT(DISTINCT shop) * CAST(1 AS DOUBLE) / NULLIF(COUNT(shop), 0)
