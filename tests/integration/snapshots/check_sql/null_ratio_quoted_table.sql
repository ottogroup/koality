-- query
SELECT

            CASE
                WHEN COUNT(*) = 0 THEN 0.0
                ELSE COUNTIF("group" IS NULL) * 1e0 / COUNT(*)
            END AS group_null_ratio

        FROM
            "koality_stage".main."`keywords`"

WHERE
    CAST("select" AS DATE) = DATE '2024-01-10'
AND
    "order" = 'A'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', '`keywords`') AS empty_table
        FROM
            "koality_stage".main."`keywords`"

WHERE
    CAST("select" AS DATE) = DATE '2024-01-10'
AND
    "order" = 'A'

-- source aggregate (duckdb)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT("group")) * 1e0 / COUNT(*) END

-- source aggregate (bigquery)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT(`group`)) * 1e0 / COUNT(*) END

-- source aggregate (snowflake)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT("GROUP")) * CAST(1 AS DOUBLE) / COUNT(*) END
