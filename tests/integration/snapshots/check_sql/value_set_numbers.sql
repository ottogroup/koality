-- query
SELECT
            (MAX(CASE WHEN CASE WHEN regexp_matches(typeof(amount), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(amount), 'ENUM(') THEN CAST(amount AS VARCHAR) = '10' ELSE amount = 10 END THEN 1 ELSE 0 END) + MAX(CASE WHEN CASE WHEN regexp_matches(typeof(amount), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(amount), 'ENUM(') THEN CAST(amount AS VARCHAR) = '40' ELSE amount = 40 END THEN 1 ELSE 0 END) + MAX(CASE WHEN CASE WHEN regexp_matches(typeof(amount), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(amount), 'ENUM(') THEN CAST(amount AS VARCHAR) = '50' ELSE amount = 50 END THEN 1 ELSE 0 END)) * 1e0 / 3 AS amount_expected_values_ratio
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
(MAX(CASE WHEN CASE WHEN regexp_matches(typeof(amount), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(amount), 'ENUM(') THEN CAST(amount AS VARCHAR) = '10' ELSE amount = 10 END THEN 1 ELSE 0 END) + MAX(CASE WHEN CASE WHEN regexp_matches(typeof(amount), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(amount), 'ENUM(') THEN CAST(amount AS VARCHAR) = '40' ELSE amount = 40 END THEN 1 ELSE 0 END) + MAX(CASE WHEN CASE WHEN regexp_matches(typeof(amount), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(amount), 'ENUM(') THEN CAST(amount AS VARCHAR) = '50' ELSE amount = 50 END THEN 1 ELSE 0 END)) * 1e0 / 3
