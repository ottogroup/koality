-- query
SELECT
            shop, COUNT(*) AS shop_occurrence_max
        FROM
            "koality_stage".main."ShopOrders_23c44ce3"

            WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
            GROUP BY shop
            ORDER BY shop_occurrence_max DESC
            LIMIT 1  -- only the first entry is needed

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage".main."ShopOrders_23c44ce3"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
