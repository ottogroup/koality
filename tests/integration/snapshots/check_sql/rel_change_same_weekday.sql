-- query
WITH

            days AS (
                SELECT
                    CAST(d AS DATE) AS koality_day,
                    CAST(MAX(revenue) AS DOUBLE) AS koality_value
                FROM
                    "koality_stage".main."daily_metrics"
                WHERE
                    CAST(d AS DATE) BETWEEN (DATE '2024-01-10' - INTERVAL 9 DAY)
                    AND DATE '2024-01-10'

                GROUP BY
                    CAST(d AS DATE)
            ),
            history AS (
                SELECT
                    AVG(koality_value) AS koality_average
                FROM
                    days
                WHERE
                    koality_day < DATE '2024-01-10'
                    AND date_diff('day', koality_day, DATE '2024-01-10') % 7 = 0
            ),
            checked AS (
                SELECT
                    MAX(koality_value) AS koality_value
                FROM
                    days
                WHERE
                    koality_day = DATE '2024-01-10'
            )
        SELECT
            CASE
                WHEN koality_average = 0 AND koality_value = 0 THEN 0.0
                WHEN koality_average = 0 THEN SIGN(koality_value) * CAST('Infinity' AS DOUBLE)
                ELSE ROUND((koality_value - koality_average) / ABS(koality_average), 3)
            END AS revenue_max_rel_change
        FROM
            checked
        JOIN
            history
        ON TRUE

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'daily_metrics') AS empty_table
        FROM
            "koality_stage".main."daily_metrics"
        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
