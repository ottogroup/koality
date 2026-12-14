-- query
SELECT

            CASE
                WHEN COUNT(*) = 0 THEN 0.0
                ELSE COUNTIF("info_shop" IS NULL) * 1e0 / COUNT(*)
            END AS shop_null_ratio

        FROM
            "koality_stage".main."events"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'events') AS empty_table
        FROM
            "koality_stage".main."events"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- source aggregate (duckdb)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT(info."shop")) * 1e0 / COUNT(*) END

-- source aggregate (bigquery)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT(`info`.`shop`)) * 1e0 / COUNT(*) END

-- source aggregate (snowflake)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT(info."shop")) * CAST(1 AS DOUBLE) / COUNT(*) END
