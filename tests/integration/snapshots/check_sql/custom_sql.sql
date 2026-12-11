-- query
SELECT
            CAST((
                SELECT COUNT(*) + SUM(amount) FROM "koality_stage".main."ShopOrders_23c44ce3" WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop = 'O''Brien'
            ) AS DOUBLE) AS rows_plus_amount

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage".main."ShopOrders_23c44ce3"
        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop = 'O''Brien'
