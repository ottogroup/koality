-- query
SELECT
            AVG(IF(status IN ('ok'), 1, 0)) AS status_rolling_values_in_set_ratio
        FROM
            "koality_stage".main."ShopOrders_23c44ce3"
        WHERE
    CAST(d AS DATE) BETWEEN (DATE '2024-01-10' - INTERVAL 14 DAY) AND DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage".main."ShopOrders_23c44ce3"
        WHERE
    CAST(d AS DATE) BETWEEN (DATE '2024-01-10' - INTERVAL 14 DAY) AND DATE '2024-01-10'

-- source aggregate (duckdb)
AVG(IF(status IN ('ok'), 1, 0))

-- source aggregate (bigquery)
AVG(IF(status IN ('ok'), 1, 0))
