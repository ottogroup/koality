-- query
SELECT
            AVG(IF(amount >= 0 AND amount <= 30, 1, 0)) AS amount_range_ratio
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
AVG(IF(amount >= 0 AND amount <= 30, 1, 0))

-- source aggregate (bigquery)
AVG(IF(amount >= 0 AND amount <= 30, 1, 0))
