-- query
SELECT
            COUNT(*) AS row_count
        FROM
            "koality_stage".main."flags"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    active = TRUE

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'flags') AS empty_table
        FROM
            "koality_stage".main."flags"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    active = TRUE

-- source aggregate (duckdb)
COUNT(*)

-- source aggregate (bigquery)
COUNT(*)

-- source aggregate (snowflake)
COUNT(*)
