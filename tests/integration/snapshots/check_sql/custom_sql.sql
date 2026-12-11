-- query
SELECT
            CAST((
                SELECT COUNT(*) + SUM(amount) FROM "koality_stage"."koality_23c44ce3"."ShopOrders" WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop = 'O''Brien'
            ) AS DOUBLE) AS rows_plus_amount

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"
        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop = 'O''Brien'
