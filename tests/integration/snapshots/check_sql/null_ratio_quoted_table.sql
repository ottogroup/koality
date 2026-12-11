-- query
SELECT

            CASE
                WHEN COUNT(*) = 0 THEN 0.0
                ELSE ROUND(COUNTIF("group" IS NULL) / COUNT(*), 3)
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
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND((COUNT(*) - COUNT("group")) * 1e0 / COUNT(*), 3) END

-- source aggregate (bigquery)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND((COUNT(*) - COUNT(`group`)) * 1e0 / COUNT(*), 3) END

-- source aggregate (snowflake)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND((COUNT(*) - COUNT("GROUP")) * 1e0 / COUNT(*), 3) END
