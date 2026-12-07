-- query
WITH
            base AS (
                SELECT
                    DATE(d) AS koality_day,
                    revenue AS koality_value
                FROM
                    "koality_stage".main."daily_metrics"
                WHERE
                    DATE(d) BETWEEN (DATE '2024-01-10' - INTERVAL 9 DAY)
                    AND DATE '2024-01-10'

            ),
            compare AS (
                SELECT * FROM base WHERE koality_day < DATE '2024-01-10'
            ),
            slice AS (
                SELECT * FROM base WHERE koality_day = DATE '2024-01-10'
            ),
            percentiles AS (
                SELECT
                  QUANTILE_CONT(CAST(koality_value AS DOUBLE), 0.25) AS q25,
                  QUANTILE_CONT(CAST(koality_value AS DOUBLE), 0.75) AS q75,
                  COUNT(koality_value) AS koality_history
                FROM
                  compare
            ),
            stats AS (
                SELECT
                  * exclude (koality_value),
                  koality_value AS revenue_outlier_iqr_both_1_5,
                  (percentiles.q25 - 1.5 * (percentiles.q75 - percentiles.q25)) AS lower_threshold,
                  (percentiles.q75 + 1.5 * (percentiles.q75 - percentiles.q25)) AS upper_threshold,
                FROM
                  slice
                LEFT JOIN percentiles
                ON TRUE
                ORDER BY isnan(CAST(koality_value AS DOUBLE)) DESC NULLS LAST, ABS(CAST(koality_value AS DOUBLE) - (percentiles.q25 + percentiles.q75) / 2) DESC NULLS LAST, CAST(koality_value AS DOUBLE) DESC NULLS LAST
                LIMIT 1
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

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
