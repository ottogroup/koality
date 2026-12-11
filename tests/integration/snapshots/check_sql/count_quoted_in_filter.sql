-- query
SELECT
            COUNT(*) AS row_count
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop IN ('O''Brien', 'B')

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop IN ('O''Brien', 'B')

-- source aggregate (duckdb)
COUNT(*)

-- source aggregate (bigquery)
COUNT(*)

-- source aggregate (snowflake)
COUNT(*)
