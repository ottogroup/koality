-- query
SELECT
            (MAX(CASE WHEN CASE WHEN regexp_matches(typeof(shop), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(shop), 'ENUM(') THEN CAST(shop AS VARCHAR) = '5' ELSE shop = 5 END THEN 1 ELSE 0 END) + MAX(CASE WHEN CASE WHEN regexp_matches(typeof(shop), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(shop), 'ENUM(') THEN CAST(shop AS VARCHAR) = 'A' ELSE shop = 'A' END THEN 1 ELSE 0 END)) * 1e0 / 2 AS shop_expected_values_ratio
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
(MAX(CASE WHEN CASE WHEN regexp_matches(typeof(shop), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(shop), 'ENUM(') THEN CAST(shop AS VARCHAR) = '5' ELSE shop = 5 END THEN 1 ELSE 0 END) + MAX(CASE WHEN CASE WHEN regexp_matches(typeof(shop), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(shop), 'ENUM(') THEN CAST(shop AS VARCHAR) = 'A' ELSE shop = 'A' END THEN 1 ELSE 0 END)) * 1e0 / 2
