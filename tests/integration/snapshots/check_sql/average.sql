-- query
SELECT
            AVG(amount) AS amount_avg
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
AVG(amount)

-- source aggregate (bigquery)
AVG(amount)
