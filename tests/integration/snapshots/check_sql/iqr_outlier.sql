-- query
WITH
            base AS (
                SELECT
                    DATE(d) AS d,
                    revenue

                FROM
                    "koality_stage".main."daily_metrics"
                WHERE
                    DATE(d) BETWEEN (DATE '2024-01-10' - INTERVAL 9 DAY)
                    AND DATE '2024-01-10'

            ),
            compare AS (
                SELECT * FROM base WHERE d < DATE '2024-01-10'
            ),
            slice AS (
                SELECT * FROM base WHERE d = DATE '2024-01-10'
            ),
            percentiles AS (
                SELECT
                  QUANTILE_CONT(CAST(revenue AS DOUBLE), 0.25) AS q25,
                  QUANTILE_CONT(CAST(revenue AS DOUBLE), 0.75) AS q75
                FROM
                  compare
            ),
            stats AS (
                SELECT
                  * exclude (revenue),
                  revenue AS revenue_outlier_iqr_both_1_5,
                  (percentiles.q25 - 1.5 * (percentiles.q75 - percentiles.q25)) AS lower_threshold,
                  (percentiles.q75 + 1.5 * (percentiles.q75 - percentiles.q25)) AS upper_threshold,
                FROM
                  slice
                LEFT JOIN percentiles
                ON TRUE
            )


            SELECT
                *
            FROM
                stats

-- data exists query
SELECT
            IF(COUNTIF(revenue IS NOT NULL) > 0, '', 'daily_metrics') AS empty_table
        FROM
            "koality_stage".main."daily_metrics"

WHERE CAST(d AS DATE) = DATE '2024-01-10'
