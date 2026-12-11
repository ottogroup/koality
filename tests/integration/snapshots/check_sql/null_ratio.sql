-- query
SELECT

            CASE
                WHEN COUNT(*) = 0 THEN 0.0
                ELSE ROUND(COUNTIF(amount IS NULL) / COUNT(*), 3)
            END AS amount_null_ratio

        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- source aggregate (duckdb)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND((COUNT(*) - COUNT(amount)) * 1e0 / COUNT(*), 3) END

-- source aggregate (bigquery)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND((COUNT(*) - COUNT(amount)) * 1e0 / COUNT(*), 3) END

-- source aggregate (snowflake)
CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND((COUNT(*) - COUNT(amount)) * 1e0 / COUNT(*), 3) END
