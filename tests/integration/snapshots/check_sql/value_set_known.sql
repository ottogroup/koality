-- query
SELECT
            AVG(IF(koality_value IS NOT NULL AND koality_first_day < DATE '2024-01-10', 1, 0)) AS skuCode_known_values_ratio
        FROM
            (
            SELECT
                skuCode AS koality_value,
                CAST(d AS DATE) AS koality_day,
                MIN(CAST(d AS DATE)) OVER (PARTITION BY skuCode) AS koality_first_day
            FROM
                "koality_stage"."koality_23c44ce3"."ShopOrders"
            WHERE
    CAST(d AS DATE) BETWEEN (DATE '2024-01-10' - INTERVAL 3 DAY) AND DATE '2024-01-10'
        ) AS knno_own_rows
        WHERE
            koality_day = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"
        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
