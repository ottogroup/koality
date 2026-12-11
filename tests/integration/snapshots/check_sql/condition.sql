-- query
SELECT
            CAST((
                SELECT AVG(IF(COALESCE((
amount < 35 OR status = 'cancelled'
), FALSE), 1, 0)) FROM "koality_stage"."koality_23c44ce3"."ShopOrders" WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
            ) AS DOUBLE) AS small_or_cancelled

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"
        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
