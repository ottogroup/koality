-- query
SELECT
            COUNT(*) AS d_gap_days
        FROM
            (
            SELECT
                CAST(window_days.day AS DATE) AS day,
                COALESCE(counts.koality_rows, 0) AS count
            FROM
                generate_series(DATE '2024-01-08', DATE '2024-01-10', INTERVAL 1 DAY) AS window_days(day)
                LEFT JOIN (
        SELECT
            CAST(d AS DATE) AS koality_day,
            COUNT(*) AS koality_rows
        FROM
            "ShopOrders"
        WHERE
    CAST(d AS DATE) BETWEEN DATE '2024-01-08' AND DATE '2024-01-10'
        GROUP BY
            CAST(d AS DATE)
        ) AS counts ON CAST(counts.koality_day AS DATE) = CAST(window_days.day AS DATE)
            WHERE
                COALESCE(counts.koality_rows, 0) < 3
        ) AS gaps

-- data exists query
SELECT
            '' AS empty_table
        FROM
            (SELECT COUNT(*) FROM (
        SELECT
            CAST(d AS DATE) AS koality_day,
            COUNT(*) AS koality_rows
        FROM
            "ShopOrders"
        WHERE
    CAST(d AS DATE) BETWEEN DATE '2024-01-08' AND DATE '2024-01-10'
        GROUP BY
            CAST(d AS DATE)
        ) AS counts) AS rows_per_day
