-- query
SELECT
            COUNT(*) AS row_count
        FROM
            "koality_stage".main."loads"

WHERE
    CAST(event_time AS DATE) < DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'loads') AS empty_table
        FROM
            "koality_stage".main."loads"

WHERE
    CAST(event_time AS DATE) < DATE '2024-01-10'

-- source aggregate (duckdb)
COUNT(*)

-- source aggregate (bigquery)
COUNT(*)

-- source aggregate (snowflake)
COUNT(*)
