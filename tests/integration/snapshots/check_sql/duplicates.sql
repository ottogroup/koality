-- query
SELECT
            COUNT(*) - COUNT(DISTINCT skuCode) AS skuCode_duplicates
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
COUNT(*) - COUNT(DISTINCT skuCode)

-- source aggregate (bigquery)
COUNT(*) - COUNT(DISTINCT skuCode)

-- source aggregate (snowflake)
COUNT(*) - COUNT(DISTINCT skuCode)
