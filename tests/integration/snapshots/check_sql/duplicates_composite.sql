-- query
SELECT
            COUNT(*) - COUNT(DISTINCT (d, skuCode)) AS d_skuCode_duplicates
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
