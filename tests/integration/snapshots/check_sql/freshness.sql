-- query
SELECT
            ROUND((epoch(TIMESTAMP '2024-01-11 00:00:00') - epoch(latest)) / 3600, 3) AS d_freshness_hours
        FROM
            (
        SELECT
            MAX(d) AS latest
        FROM
            "ShopOrders"
        WHERE
    CAST(d AS DATE) <= DATE '2024-01-10'
        ) AS latest_value

-- data exists query
SELECT
            IF(MAX(latest) IS NULL, 'ShopOrders', '') AS empty_table
        FROM
            (
        SELECT
            MAX(d) AS latest
        FROM
            "ShopOrders"
        WHERE
    CAST(d AS DATE) <= DATE '2024-01-10'
        ) AS latest_value
