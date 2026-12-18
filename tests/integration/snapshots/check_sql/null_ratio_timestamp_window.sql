-- query
SELECT

            CASE
                WHEN COUNT(*) = 0 THEN 0.0
                ELSE COUNTIF(loaded_at IS NULL) * 1e0 / COUNT(*)
            END AS loaded_at_null_ratio_2d

        FROM
            "koality_stage".main."loads"

WHERE
    CAST(event_time AS DATE) BETWEEN (DATE '2024-01-10' - INTERVAL 1 DAY) AND DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'loads') AS empty_table
        FROM
            "koality_stage".main."loads"

WHERE
    CAST(event_time AS DATE) BETWEEN (DATE '2024-01-10' - INTERVAL 1 DAY) AND DATE '2024-01-10'

-- source aggregate (duckdb)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT(loaded_at)) * 1e0 / COUNT(*) END

-- source aggregate (bigquery)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT(loaded_at)) * 1e0 / COUNT(*) END

-- source aggregate (snowflake)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT(loaded_at)) * CAST(1 AS DOUBLE) / COUNT(*) END
