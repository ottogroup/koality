-- query
SELECT
            COUNT(*) - COUNT(DISTINCT (d, skuCode)) AS d_skuCode_duplicates
        FROM
            "koality_stage".main."ShopOrders_23c44ce3"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage".main."ShopOrders_23c44ce3"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- source aggregate (duckdb)
COUNT(*) - COUNT(DISTINCT (d, skuCode))

-- source aggregate (bigquery)
COUNT(*) - COUNT(DISTINCT TO_JSON_STRING(STRUCT(d, skuCode)))
