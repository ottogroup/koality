-- query
SELECT
            AVG(IF(regexp_matches(skuCode, '^[A-Z]-[0-9]$'), 1, 0)) AS skuCode_regex_match_ratio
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
AVG(CASE WHEN regexp_matches(skuCode, '^[A-Z]-[0-9]$') THEN 1e0 ELSE 0e0 END)

-- source aggregate (bigquery)
AVG(CASE WHEN REGEXP_CONTAINS(skuCode, '^[A-Z]-[0-9]$') THEN 1e0 ELSE 0e0 END)

-- source aggregate (snowflake)
AVG(CASE WHEN REGEXP_INSTR(skuCode, '^[A-Z]-[0-9]$') > 0 THEN CAST(1 AS DOUBLE) ELSE CAST(0 AS DOUBLE) END)
