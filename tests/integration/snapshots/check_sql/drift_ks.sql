-- query
WITH

        days AS (
            SELECT
                CAST(d AS DATE) = DATE '2024-01-10' AS is_current,
                amount AS value
            FROM
                "koality_stage"."koality_23c44ce3"."ShopOrders"
            WHERE
                CAST(d AS DATE) BETWEEN DATE '2024-01-10' - INTERVAL 3 DAY AND DATE '2024-01-10'
                AND amount IS NOT NULL

        ),
        counts AS (
            SELECT
                NULLIF(COUNT(*) FILTER (WHERE is_current), 0) AS current_rows,
                NULLIF(COUNT(*) FILTER (WHERE NOT is_current), 0) AS reference_rows
            FROM
                days
        ),
        distributions AS (
            SELECT
                SUM(COUNT(*) FILTER (WHERE is_current)) OVER (ORDER BY value) / ANY_VALUE(current_rows) AS actual,
                SUM(COUNT(*) FILTER (WHERE NOT is_current)) OVER (ORDER BY value) / ANY_VALUE(reference_rows)
                    AS expected
            FROM
                days, counts
            GROUP BY
                value
        )
        SELECT
            ROUND(MAX(ABS(actual - expected)), 4) AS amount_ks
        FROM
            distributions

-- data exists query
SELECT
            IF(COUNT(amount) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"
        WHERE
            CAST(d AS DATE) = DATE '2024-01-10'
