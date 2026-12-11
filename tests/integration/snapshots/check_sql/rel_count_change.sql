-- query
WITH
            base AS (
                SELECT
                    CAST(d AS DATE) AS date_col_cast,
                    COUNT(DISTINCT shop) AS dist_cnt
                FROM
                    "koality_stage"."koality_23c44ce3"."ShopOrders"
                WHERE
                    CAST(d AS DATE) BETWEEN (DATE '2024-01-10' - INTERVAL 7 DAY)
                    AND DATE '2024-01-10'

                GROUP BY
                    CAST(d AS DATE)
            ),
            rolling_avgs AS (
                SELECT
                    AVG(dist_cnt) AS rolling_avg
                FROM
                    base
                WHERE
                    date_col_cast BETWEEN (DATE '2024-01-10' - INTERVAL 7 DAY)
                AND
                    (DATE '2024-01-10' - INTERVAL 1 DAY)
            ),

            -- Helper is needed to cover case where no current data is available
            dist_cnt_helper AS (
                SELECT
                    MAX(dist_cnt) AS dist_cnt
                FROM
                    (
                        SELECT dist_cnt FROM base WHERE date_col_cast = DATE '2024-01-10'
                        UNION ALL
                        SELECT 0 AS dist_cnt
                    )
            )

            SELECT
                CASE
                    WHEN rolling_avg = 0 THEN IF(dist_cnt = 0, 0.0, CAST('Infinity' AS DOUBLE))
                    ELSE ROUND((dist_cnt - rolling_avg) / rolling_avg, 3)
                END AS shop_count_change
            FROM
                dist_cnt_helper
            JOIN
                rolling_avgs
            ON TRUE

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
