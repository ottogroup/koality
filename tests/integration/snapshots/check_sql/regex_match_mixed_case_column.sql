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
AVG(IF(regexp_matches(skuCode, '^[A-Z]-[0-9]$'), 1, 0))

-- source aggregate (bigquery)
AVG(IF(REGEXP_CONTAINS(skuCode, '^[A-Z]-[0-9]$'), 1, 0))
