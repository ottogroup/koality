-- query
SELECT
            (MAX(CASE WHEN shop = 'A' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'O''Brien' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'Z' THEN 1 ELSE 0 END)) * 1e0 / 3 AS shop_expected_values_ratio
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
(MAX(CASE WHEN shop = 'A' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'O''Brien' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'Z' THEN 1 ELSE 0 END)) * 1e0 / 3

-- source aggregate (bigquery)
(MAX(CASE WHEN shop = 'A' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'O\'Brien' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'Z' THEN 1 ELSE 0 END)) * 1e0 / 3

-- source aggregate (snowflake)
(MAX(CASE WHEN shop = 'A' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'O''Brien' THEN 1 ELSE 0 END) + MAX(CASE WHEN shop = 'Z' THEN 1 ELSE 0 END)) * CAST(1 AS DOUBLE) / 3
