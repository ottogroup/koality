-- query
SELECT
            AVG(IF(TRY_CAST(amount AS DECIMAL(18, 2)) >= 0 AND TRY_CAST(amount AS DECIMAL(18, 2)) <= 20, 1, 0)) AS amount_as_decimal_18_2_range_ratio
        FROM
            "koality_stage".main."raw_orders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'raw_orders') AS empty_table
        FROM
            "koality_stage".main."raw_orders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- source aggregate (duckdb)
AVG(CASE WHEN TRY_CAST(amount AS DECIMAL(18, 2)) >= 0 AND TRY_CAST(amount AS DECIMAL(18, 2)) <= 20 THEN 1e0 ELSE 0e0 END)
