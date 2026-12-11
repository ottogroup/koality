-- query
SELECT
            CAST((
                SELECT AVG(IF(COALESCE((
TRY_CAST(amount AS DOUBLE) > 20
), FALSE), 1, 0)) FROM "koality_stage".main."raw_orders" WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
            ) AS DOUBLE) AS large_amount_share

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'raw_orders') AS empty_table
        FROM
            "koality_stage".main."raw_orders"
        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
