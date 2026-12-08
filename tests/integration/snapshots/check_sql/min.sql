-- query
SELECT
            MIN(amount) AS amount_min
        FROM
            "koality_stage".main."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage".main."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- source aggregate (duckdb)
MIN(amount)

-- source aggregate (bigquery)
MIN(amount)
